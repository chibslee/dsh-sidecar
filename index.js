/**
 * Follow-up marks and side-channel questions, Host half.
 *
 * Marks live in plugin-owned JSON under `$DSH_HOME/sidecar/sessions/`, never in
 * the session log: a mark must not enter the model's context, so it cannot be a
 * session event. The side-channel conversation runs in one child Session per
 * main Session, created through the `agents` service. That child has its own
 * log, so a follow-up answer never lands in the main conversation.
 *
 * Transport is an exact Connection Fetch route under `/api`, not a bare web
 * route: it rides the same browser-authentication fence as every other `/api`
 * call, so another local process cannot read a Session's marks or drive its
 * child. `connection.rpc.handle` would be the natural API, but this build binds
 * the channel back to the Connection plugin's own context, which has no
 * `webServer` in scope, so it throws `cannot get property "webServer" without
 * inject` for every caller. An exact Fetch route registers through the owning
 * context instead and is dispatched by the shared `/api` carrier.
 */
import crypto from 'node:crypto'
import { mkdir, readFile, rename, stat, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'

export const name = 'sidecar'
export const inject = ['connection', 'agents', 'sessionPersistence']

/** Exact path served by the shared authenticated `/api` carrier. */
const ROUTE = '/api/sidecar'
const STREAM_ROUTE = '/api/sidecar-stream'
const MAX_MARKS = 500
const MAX_THREAD = 60
const STREAM_CAP = 32000

const DSH_HOME = process.env.DSH_HOME || path.join(os.homedir(), '.dsh')
const DATA_DIR = path.join(DSH_HOME, 'sidecar', 'sessions')
/** Marks written by the pre-rename plugin; read once so nothing is lost on upgrade. */
const LEGACY_DIR = path.join(DSH_HOME, 'aside', 'sessions')

let pluginCtx = null
const cache = new Map()
const live = new Map()
const queues = new Map()
const children = new Map()
const handles = new Set()
/** markId -> { cancel(reason) } for answers that can still be aborted. */
const running = new Map()

const now = () => Date.now()

function messageOf(error) {
  return error && error.message ? error.message : String(error)
}

function fileOf(sessionId) {
  const slug = Buffer.from(String(sessionId), 'utf8').toString('base64url')
  return path.join(DATA_DIR, `${slug}.json`)
}

/**
 * Stable fingerprint of a quoted passage, ignoring whitespace the renderer may
 * reflow. The client recomputes it over the text it found, so a mark can tell
 * "the same words are still here" from "the message was edited since".
 */
function hashQuote(text) {
  const flat = String(text || '').replace(/\s+/g, '')
  return crypto.createHash('sha256').update(flat, 'utf8').digest('hex')
}

function flatLength(text) {
  return String(text || '').replace(/\s+/g, '').length
}

function blankState(sessionId) {
  return { version: 1, sessionId: String(sessionId), marks: [] }
}

function normalizeMark(mark) {
  const quote = typeof mark.quote === 'string' ? mark.quote : ''
  const status = typeof mark.status === 'string' ? mark.status : 'noted'
  return {
    id: mark.id,
    kind: mark.kind === 'question' ? 'question' : 'note',
    quote,
    quoteHash: typeof mark.quoteHash === 'string' && mark.quoteHash ? mark.quoteHash : hashQuote(quote),
    quoteLen: Number.isSafeInteger(mark.quoteLen) ? mark.quoteLen : flatLength(quote),
    prefix: typeof mark.prefix === 'string' ? mark.prefix : '',
    suffix: typeof mark.suffix === 'string' ? mark.suffix : '',
    turn: Number.isSafeInteger(mark.turn) ? mark.turn : null,
    note: typeof mark.note === 'string' ? mark.note : '',
    // A run interrupted by a restart would otherwise keep the mark "running"
    // forever, which blocks re-asking it from the rail.
    status: status === 'running' ? 'failed' : status,
    thread: Array.isArray(mark.thread) ? mark.thread.filter(row => row && typeof row.text === 'string') : [],
    sidecarSessionId: typeof mark.sidecarSessionId === 'string' ? mark.sidecarSessionId : '',
    createdAt: Number.isFinite(mark.createdAt) ? mark.createdAt : now(),
    updatedAt: Number.isFinite(mark.updatedAt) ? mark.updatedAt : now(),
  }
}

async function loadSession(sessionId) {
  const key = String(sessionId)
  const hit = cache.get(key)
  if (hit !== undefined) return hit
  let state = blankState(key)
  let migrated = false
  let raw = null
  try {
    raw = await readFile(fileOf(key), 'utf8')
  } catch (error) {
    if (error && error.code !== 'ENOENT') throw error
    try {
      raw = await readFile(path.join(LEGACY_DIR, path.basename(fileOf(key))), 'utf8')
      migrated = true
    } catch (legacyError) {
      if (legacyError && legacyError.code !== 'ENOENT') throw legacyError
    }
  }
  try {
    const parsed = raw === null ? null : JSON.parse(raw)
    if (parsed && Array.isArray(parsed.marks)) {
      state = {
        version: 1,
        sessionId: key,
        marks: parsed.marks.filter(mark => mark && typeof mark.id === 'string').map(normalizeMark),
      }
    }
  } catch {
    // A corrupt file must not wedge the rail; start empty rather than throw.
  }
  cache.set(key, state)
  if (migrated) {
    // Rewrite under the new home so the next read is a plain hit.
    try {
      await saveSession(key, state)
    } catch {
      // Migration is a convenience, not a precondition.
    }
  }
  return state
}

async function saveSession(sessionId, state) {
  const key = String(sessionId)
  state.marks = state.marks.slice(-MAX_MARKS)
  cache.set(key, state)
  await mkdir(DATA_DIR, { recursive: true })
  const target = fileOf(key)
  const temp = `${target}.${crypto.randomUUID()}.tmp`
  await writeFile(temp, JSON.stringify(state, null, 2), 'utf8')
  await rename(temp, target)
}

const SSE_ENCODER = new TextEncoder()

function sseChunk(event, data) {
  return SSE_ENCODER.encode(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`)
}

/** Push one frame to every browser watching this mark; a dead socket is dropped. */
function emitLive(markId, event) {
  const entry = live.get(markId)
  if (entry === undefined) return
  for (const listener of Array.from(entry.listeners)) {
    try {
      listener(event)
    } catch {
      entry.listeners.delete(listener)
    }
  }
}

/** Finish every watcher before the entry disappears, so no rail waits forever. */
function closeLive(markId) {
  const entry = live.get(markId)
  if (entry === undefined) return
  for (const listener of Array.from(entry.listeners)) {
    try {
      listener({ type: 'done', data: {} })
    } catch {
      // Subscriber already gone.
    }
  }
  entry.listeners.clear()
  live.delete(markId)
}

function withLive(mark) {
  const stream = live.get(mark.id)
  const ticket = running.get(mark.id)
  const extra = stream === undefined ? {} : { live: stream.text }
  if (ticket !== undefined) return { ...mark, ...extra, cancellable: true }
  // A "running" left behind by a host process that has since restarted will never
  // finish; report it as stalled so the rail offers a retry instead of a spinner.
  if (mark.status === 'running') return { ...mark, ...extra, status: 'stalled' }
  return { ...mark, ...extra }
}

function publicMarks(state) {
  return state.marks.map(withLive)
}

function requireMark(state, id) {
  const mark = state.marks.find(row => row.id === id)
  if (mark === undefined) throw new Error(`mark "${id}" was not found`)
  return mark
}

function requireSession(payload) {
  const sessionId = String((payload && payload.sessionId) || '')
  if (sessionId.length === 0) throw new Error('sessionId is required')
  return sessionId
}

/** Serialize work per Session so two questions never share one child turn. */
function enqueue(sessionId, task) {
  const key = String(sessionId)
  const previous = queues.get(key) ?? Promise.resolve()
  const next = previous.then(task, task)
  queues.set(key, next.then(() => undefined, () => undefined))
  return next
}

function childIdOf(sessionId) {
  const digest = crypto.createHash('sha1').update(String(sessionId)).digest('hex').slice(0, 16)
  return `sidecar-${digest}`
}

/** Below this a copied output cap would truncate side answers instead of saving anything. */
const MAX_TOKENS_FLOOR = 8192

function childOptions(parent) {
  const base = parent && parent.options ? parent.options : {}
  const options = {}
  for (const key of ['provider', 'model', 'reasoningEffort']) {
    if (base[key] !== undefined) options[key] = base[key]
  }
  // A tight cap set to keep a long main-session reply short would silently cut
  // every side answer in half; a generous one is worth keeping.
  if (typeof base.maxTokens === 'number' && base.maxTokens >= MAX_TOKENS_FLOOR) {
    options.maxTokens = base.maxTokens
  }
  return options
}

/**
 * A child Session records its route once, at creation, and then replays that
 * recorded selection for every later step. The main Session is free to switch
 * provider or model between asks, so without this the side channel keeps
 * answering on whatever route it happened to be born with — which is felt as
 * "the sidecar's model is weaker". Re-record the child's selection to match the
 * parent's live route before each child turn; DSH treats an equal selection as
 * a no-op, so a steady route writes nothing.
 */
function syncRoute(agent, parent) {
  try {
    if (!agent || !agent.model) return
    const wanted = childOptions(parent)
    if (wanted.provider === undefined || wanted.model === undefined) return
    const current = agent.model.current()
    const sameRoute = current !== undefined
      && current.provider === wanted.provider && current.model === wanted.model
    const sameEffort = wanted.reasoningEffort === undefined
      || (current !== undefined && current.reasoningEffort === wanted.reasoningEffort)
    if (sameRoute && sameEffort) return
    const selection = { provider: wanted.provider, model: wanted.model }
    if (wanted.reasoningEffort !== undefined) selection.reasoningEffort = wanted.reasoningEffort
    agent.model.select(selection)
  } catch {
    // An unrecordable route must not fail the answer itself; the old one still works.
  }
}

/** One side-channel child per main Session, resumed instead of duplicated. */
async function ensureChild(sessionId, parent) {
  const key = String(sessionId)
  const header = parent && parent.session ? parent.session.header : undefined
  const cwd = (header && typeof header.cwd === 'string' && header.cwd)
    || (parent && parent.options && typeof parent.options.cwd === 'string' && parent.options.cwd)
    || process.cwd()
  const cached = children.get(key)
  if (cached !== undefined && pluginCtx.agents.get(cached.childId) !== undefined) return cached
  const childId = childIdOf(key)

  const already = pluginCtx.agents.get(childId)
  if (already !== undefined) {
    const record = { childId, agent: already, cwd }
    children.set(key, record)
    return record
  }

  try {
    const handle = await pluginCtx.agents.resume({ resumeSessionId: childId, parentAgent: parent })
    handles.add(handle)
    const record = { childId, agent: handle.agent, handle, cwd }
    children.set(key, record)
    return record
  } catch {
    // No previous child session: create one below.
  }

  const parentDepth = Number(header && header.delegationDepth ? header.delegationDepth : 0)
  const preset = header && typeof header.agentPreset === 'string' ? header.agentPreset : ''
  const meta = {
    cwd,
    parentSession: parent.id,
    origin: 'subagent',
    delegationDepth: (Number.isFinite(parentDepth) ? parentDepth : 0) + 1,
    ...(preset ? { agentPreset: preset } : {}),
  }
  const setup = async (childCtx) => {
    try {
      const presets = childCtx.get('agentPresets')
      if (presets && typeof presets.composeFrom === 'function') await presets.composeFrom(childCtx, parent.ctx)
    } catch {
      // A default composition is still a usable isolated child.
    }
  }
  const options = childOptions(parent)
  const handle = await pluginCtx.agents.create({
    sessionId: childId,
    parentAgent: parent,
    meta,
    agentOptions: Object.keys(options).length > 0 ? options : undefined,
    setup,
  })
  handles.add(handle)
  const record = { childId, agent: handle.agent, handle, cwd }
  children.set(key, record)
  return record
}

/**
 * A side-channel child is isolated on purpose, so it has no idea what "this
 * version" or "that number" refers to. Render the newest turns of the main
 * conversation into the prompt; the child still cannot act on them.
 */
const CONTEXT_FALLBACK_TURNS = 10
const CONTEXT_TURN_CHARS = 6000
const CONTEXT_CHAR_BUDGET = 40000
const CONTEXT_NEIGHBOURS = 2
const CONTEXT_TTL_MS = 20000
const contextCache = new Map()

function textOfContent(content) {
  if (typeof content === 'string') return content
  if (!Array.isArray(content)) return ''
  const parts = []
  for (const block of content) {
    if (block !== null && typeof block === 'object' && block.type === 'text' && typeof block.text === 'string') {
      parts.push(block.text)
    }
  }
  return parts.join('\n').trim()
}

function clipText(text, limit) {
  if (text.length <= limit) return text
  const head = Math.ceil(limit * 0.7)
  const tail = limit - head
  return text.slice(0, head)
    + '\n…（中间省略 ' + (text.length - limit) + ' 字）…\n'
    + text.slice(text.length - tail)
}

async function contextRows(sessionId) {
  const key = String(sessionId)
  const at = Date.now()
  const cached = contextCache.get(key)
  if (cached !== undefined && at - cached.at < CONTEXT_TTL_MS) return cached.rows
  let rows = []
  try {
    const { events } = await readSessionEvents(key)
    let current = 0
    for (const event of events) {
      const data = event && event.data
      if (data === undefined) continue
      if (event.type === 'turn/start') {
        current = Number(data.turn) || current
        continue
      }
      if (event.type === 'user/message') {
        // Only a human prompt carries this source; injected context does not.
        if (!data.source || data.source.kind !== 'user') continue
        const body = textOfContent(data.content)
        if (body !== '') rows.push({ turn: current, role: 'user', text: body })
        continue
      }
      if (event.type === 'assistant/message') {
        const body = textOfContent(data.message && data.message.content)
        if (body !== '') rows.push({ turn: Number(data.turn) || current, role: 'assistant', text: body })
      }
    }
  } catch {
    rows = []
  }
  contextCache.set(key, { rows, at })
  return rows
}

/**
 * The transcript stores markdown, the user selects rendered text, so both sides
 * get flattened before they are compared: emphasis, code ticks, quotes and the
 * link wrappers all disappear, whitespace collapses to one space.
 */
function normForMatch(text) {
  return String(text)
    .replace(/[*_`~>#]/g, ' ')
    .replace(/!?\[([^\]]*)\]\([^)]*\)/g, '$1')
    .replace(/\s+/g, ' ')
    .trim()
}

function quoteShards(quote) {
  const norm = normForMatch(quote)
  if (norm === '') return []
  const width = 12
  if (norm.length <= width) return [norm]
  const shards = []
  for (let i = 0; i + width <= norm.length; i += 6) shards.push(norm.slice(i, i + width))
  return shards.length > 0 ? shards : [norm]
}

/**
 * The passage the user selected says which turn they are asking about. A plain
 * substring test fails on anything that spanned markdown, so the quote is cut
 * into overlapping shards and the message that covers most of them wins.
 */
function locateQuote(rows, quote) {
  const shards = quoteShards(quote)
  if (shards.length === 0) return null
  let best = null
  for (const row of rows) {
    const hay = normForMatch(row.text)
    let hit = 0
    for (const shard of shards) if (hay.includes(shard)) hit += 1
    const ratio = hit / shards.length
    if (best === null || ratio > best.ratio) best = { row, ratio }
    if (ratio >= 1) break
  }
  return best !== null && best.ratio >= 0.5 ? best : null
}

async function mainContext(sessionId, query) {
  const probe = query !== null && typeof query === 'object' ? query : {}
  const rows = await contextRows(sessionId)
  if (rows.length === 0) return ''
  const byTurn = new Map()
  for (const row of rows) {
    const list = byTurn.get(row.turn)
    if (list === undefined) byTurn.set(row.turn, [row])
    else list.push(row)
  }
  // Anchor on where the selected passage came from, keep one turn either side
  // for the argument around it, and always include the last two turns so
  // "just now" still resolves.
  const origin = locateQuote(rows, probe.quote)
  const turns = new Set()
  if (origin !== null) {
    for (let offset = -CONTEXT_NEIGHBOURS; offset <= CONTEXT_NEIGHBOURS; offset += 1) {
      const turn = origin.row.turn + offset
      if (byTurn.has(turn)) turns.add(turn)
    }
  }
  // Without a located passage fall back to the plain recent window.
  for (const turn of [...byTurn.keys()].slice(-(origin === null ? CONTEXT_FALLBACK_TURNS : 3))) turns.add(turn)
  const ordered = [...turns].sort((a, b) => a - b)
  const lines = []
  for (const turn of ordered) {
    const group = byTurn.get(turn) || []
    const said = group.filter(row => row.role === 'user').map(row => row.text).join('\n')
    let replied
    if (origin !== null && turn === origin.row.turn) {
      // Keep the turn the user pointed at whole: the passage itself plus how it ended.
      const tail = group
        .filter(row => row.role === 'assistant' && row !== origin.row)
        .slice(-1)
        .map(row => row.text)
        .join('\n')
      replied = tail !== '' && tail !== origin.row.text ? origin.row.text + '\n' + tail : origin.row.text
    } else {
      replied = group.filter(row => row.role === 'assistant').slice(-3).map(row => row.text).join('\n')
    }
    if (said !== '') lines.push('第 ' + turn + ' 轮 · 用户：' + clipText(said, 2600))
    if (replied !== '') lines.push('第 ' + turn + ' 轮 · 助手：' + clipText(replied, CONTEXT_TURN_CHARS))
  }
  return lines.length === 0 ? '' : clipText(lines.join('\n\n'), CONTEXT_CHAR_BUDGET)
}

function contextBlock(context) {
  if (!context) return []
  return [
    '【主对话上下文】以下是当前主对话最近几轮，用来理解指代（"这个版本""刚才那个数字"指什么）。不要复述它。',
    '',
    context,
    '',
  ]
}

/**
 * The child is a full agent, not a read-only answer box. Without saying so the
 * model reads an empty workspace and a question mark, then answers like it has
 * no hands — which is exactly the "capability feels limited" symptom. State the
 * tools, the directory, and the fact that a concrete ask should be executed.
 */
function abilityBlock(env) {
  const where = env && typeof env.cwd === 'string' && env.cwd !== '' ? env.cwd : '(unknown)'
  return [
    '【你的身份与能力】你是一个完整的 agent，不是只读问答框：你能用 bash、read、write、edit 等工具在工作目录里读写文件、运行命令、查看真实数据。',
    '工作目录：' + where,
    '如果这次追问是一个具体任务（改文件、跑脚本、查数据、验证一个数字），直接动手做完，然后说清楚改了哪些文件、命令是什么、输出是什么。不要只说"应该怎么改"，也不要说自己没有权限——只有工具真的报错时才说做不到，并把原始报错贴出来。',
    '只回答这一个问题，不要顺手推进主任务的其他部分。',
    '',
  ]
}

function firstPrompt(mark, question, context, env) {
  const quote = mark.quote || '(nothing was selected)'
  const lines = [
    '这是一次主对话之外的追问。只回答下面这个问题。',
    '',
    ...abilityBlock(env),
    ...contextBlock(context),
    '【选中的原文】',
    quote,
  ]
  if (mark.prefix) lines.push('', '【选段所在消息的前文】', mark.prefix)
  if (mark.suffix) lines.push('', '【选段所在消息的后文】', mark.suffix)
  lines.push('', '【我的问题】', question, '',
    '回答要求：先给结论，再给机制；长度按问题本身来，简单问题几句话就够，具体任务要给完整结果；不确定就说不确定；不要复述任务。')
  return lines.join('\n')
}

function followupPrompt(question, context, env) {
  return [
    '继续这次追问。',
    '',
    ...abilityBlock(env),
    ...contextBlock(context),
    question,
    '',
    '回答要求：先给结论，再给机制；长度按问题本身来，具体任务要给完整结果；不确定就说不确定。',
  ].join('\n')
}

/** Drive one child turn, collecting streamed text; mirrors a plain one-shot user message. */
async function askChild(childId, agent, prompt, onDelta) {
  let dispose = null
  let text = ''
  try {
    if (agent && agent.ctx && typeof agent.ctx.on === 'function') {
      dispose = agent.ctx.on('agent/assistant-stream', payload => {
        if (!payload || !payload.agent || payload.agent.id !== childId) return
        const frame = payload.frame
        if (!frame || frame.type !== 'chunk' || !frame.chunk) return
        const kind = frame.chunk.type
        if (kind !== 'text-delta' && kind !== 'reasoning-delta') return
        const delta = frame.chunk.text || ''
        if (!delta) return
        if (kind === 'text-delta') {
          text += delta
          if (text.length > STREAM_CAP) text = text.slice(text.length - STREAM_CAP)
        }
        if (onDelta !== undefined) onDelta(kind, delta)
      })
    }
    agent.followup({
      id: `sidecar-${crypto.randomUUID()}`,
      role: 'user',
      content: [{ type: 'text', text: prompt }],
      source: { kind: 'user' },
    })
    await agent.whenIdle()
    return text.trim()
  } finally {
    if (dispose !== null) {
      try {
        dispose()
      } catch {
        // best effort
      }
    }
  }
}

/**
 * One cancellable answer. The ticket exists from the moment the question is
 * accepted, so a stop request that arrives before the child turn starts still
 * lands instead of reporting "nothing is running".
 */
function makeTicket() {
  const ticket = {
    canceled: false,
    reason: '',
    agent: null,
    cancel(reason) {
      if (ticket.canceled) return
      ticket.canceled = true
      ticket.reason = reason || '已取消'
      try {
        // Abort the child turn itself, so the model call stops instead of
        // streaming into a mark nobody is reading.
        if (ticket.agent !== null && typeof ticket.agent.cancel === 'function') ticket.agent.cancel({ kind: 'user' })
      } catch {
        // The child may already be idle or gone.
      }
    },
  }
  return ticket
}

/** Stop one answer through its ticket; false when nothing is running. */
function cancelRunning(markId, reason) {
  const ticket = running.get(markId)
  if (ticket === undefined) return false
  ticket.cancel(reason)
  return true
}

async function runAsk(sessionId, markId, question, parent, ticket) {
  const key = String(sessionId)
  try {
    const child = await ensureChild(key, parent)
    ticket.agent = child.agent
    syncRoute(child.agent, parent)
    if (ticket.canceled) {
      const fresh = await loadSession(key)
      const target = fresh.marks.find(row => row.id === markId)
      if (target !== undefined) {
        target.thread.push({ role: 'assistant', text: `（已中止：${ticket.reason}）`, at: now() })
        target.status = 'canceled'
        target.updatedAt = now()
        await saveSession(key, fresh)
      }
      return
    }
    const state = await loadSession(key)
    const mark = state.marks.find(row => row.id === markId)
    if (mark === undefined) return
    const firstQuestion = mark.thread.filter(row => row.role === 'user').length === 1
    const context = await mainContext(key, { quote: mark.quote, question })
    const env = { cwd: child.cwd, sessionId: key }
    const prompt = firstQuestion
      ? firstPrompt(mark, question, context, env)
      : followupPrompt(question, context, env)
    const entry = live.get(markId)
    if (entry === undefined) live.set(markId, { text: '', thinking: '', listeners: new Set() })
    else entry.text = ''
    const started = now()
    const answer = await askChild(child.childId, child.agent, prompt, (kind, delta) => {
      const current = live.get(markId)
      if (current === undefined) return
      if (kind === 'text-delta') {
        current.text += delta
        if (current.text.length > STREAM_CAP) current.text = current.text.slice(-STREAM_CAP)
        emitLive(markId, { type: 'delta', data: { text: delta } })
      } else {
        current.thinking = (current.thinking || '') + delta
        if (current.thinking.length > STREAM_CAP) current.thinking = current.thinking.slice(-STREAM_CAP)
        emitLive(markId, { type: 'thinking', data: { text: delta } })
      }
    })
    const fresh = await loadSession(key)
    const target = fresh.marks.find(row => row.id === markId)
    if (target !== undefined) {
      if (ticket.canceled) {
        const partial = (live.get(markId) || { text: '' }).text.trim()
        target.thread.push({
          role: 'assistant',
          text: partial
            ? `（已中止：${ticket.reason}）\n\n${partial}`
            : `（已中止：${ticket.reason}）`,
          at: now(),
          ms: now() - started,
        })
        target.status = 'canceled'
      } else {
        target.thread.push({
          role: 'assistant',
          text: answer || '（子会话没有返回文字，可能只产生了工具调用，重问一次通常就好）',
          at: now(),
          ms: now() - started,
        })
        target.status = answer ? 'answered' : 'failed'
      }
      target.thread = target.thread.slice(-MAX_THREAD)
      target.sidecarSessionId = child.childId
      target.updatedAt = now()
      await saveSession(key, fresh)
    }
  } catch (error) {
    const message = messageOf(error)
    try {
      const fresh = await loadSession(key)
      const target = fresh.marks.find(row => row.id === markId)
      if (target !== undefined) {
        target.thread.push({
          role: 'assistant',
          text: ticket.canceled ? `（已中止：${ticket.reason}）` : `追问失败：${message}`,
          at: now(),
        })
        target.status = ticket.canceled ? 'canceled' : 'failed'
        target.updatedAt = now()
        await saveSession(key, fresh)
      }
    } catch {
      // The original failure is already visible through status polling.
    }
  } finally {
    running.delete(markId)
    closeLive(markId)
  }
}

/* 会话文档索引 ───────────────────────────────────────────────────────────
 * The official deliverables plugin is turn-scoped by design: its card sits at
 * the end of one turn and its review tab opens `session/<sid>/<seq>/<turn>`.
 * Nothing in DSH answers "which documents did this whole session produce", so
 * the host reads the stored log once (a read handle, no ownership, no writes)
 * and folds the two authored sources into one list: successful write/edit tool
 * calls, whose `meta.path` is absolute, and `present` deliveries, which are the
 * model declaring a file as the result. Shell redirection is invisible here —
 * that needs the git-backed changes summary, one authenticated request per
 * turn, and is deliberately left out of this pass.
 */

const DOC_TOOL_NAMES = new Set(['write', 'edit', 'str_replace_editor'])
const DOC_EXTS = [
  '.md', '.markdown', '.mdx', '.txt', '.rst', '.adoc', '.org', '.pdf', '.doc', '.docx',
  '.rtf', '.csv', '.tsv', '.xlsx', '.pptx',
]
const CODE_EXTS = [
  '.js', '.mjs', '.cjs', '.ts', '.mts', '.tsx', '.jsx', '.py', '.go', '.rs', '.java', '.kt',
  '.c', '.h', '.cc', '.cpp', '.hpp', '.cs', '.rb', '.php', '.sh', '.bash', '.zsh', '.sql',
  '.json', '.jsonl', '.yaml', '.yml', '.toml', '.ini', '.cfg', '.conf', '.css', '.scss',
  '.less', '.html', '.htm', '.vue', '.svelte', '.lua', '.pl', '.swift', '.ipynb',
]
const DOC_NAME_HINT = /(readme|report|summary|notes?|draft|handoff|plan|spec|design|changelog|analysis|memo|会议|纪要|报告|方案|总结|笔记|说明|草稿)/i
const DOC_CACHE_MS = 20000
const docCache = new Map()

function kindOfDoc(filePath) {
  const ext = path.extname(filePath).toLowerCase()
  if (CODE_EXTS.includes(ext)) return 'code'
  if (DOC_EXTS.includes(ext)) return 'doc'
  if (DOC_NAME_HINT.test(path.basename(filePath))) return 'doc'
  return 'other'
}

/** Resolve a tool-reported path against the session cwd; null when unusable. */
function absoluteOf(cwd, raw) {
  const text = typeof raw === 'string' ? raw.trim() : ''
  if (text === '') return null
  if (text.startsWith('file://')) {
    try {
      return decodeURIComponent(new URL(text).pathname)
    } catch {
      return null
    }
  }
  if (path.isAbsolute(text)) return text
  return cwd === '' ? null : path.resolve(cwd, text)
}

/**
 * The path a mutation tool intended to write, mirroring the official rule.
 * `arguments` is a raw JSON string on a native `tool/call` and an already
 * parsed value on a `tool/ptc-dispatch`, so both shapes are accepted.
 */
function docPathFromCall(name, argsRaw) {
  if (!DOC_TOOL_NAMES.has(name)) return null
  let args = argsRaw
  if (typeof argsRaw === 'string') {
    try {
      args = JSON.parse(argsRaw)
    } catch {
      return null
    }
  }
  if (args === null || typeof args !== 'object') return null
  if (name === 'str_replace_editor') {
    const command = String(args.command === undefined ? '' : args.command)
    if (command !== 'create' && command !== 'str_replace' && command !== 'insert') return null
    return typeof args.path === 'string' ? args.path : null
  }
  return typeof args.file_path === 'string' ? args.file_path : null
}

/** Open a read handle, take the whole log, close it. Never mutates storage. */
async function readSessionEvents(sessionId) {
  const persistence = pluginCtx === null ? null : pluginCtx.sessionPersistence
  if (persistence === null || persistence === undefined || typeof persistence.open !== 'function') {
    throw new Error('主机没有提供 sessionPersistence，读不到会话日志')
  }
  const handle = await persistence.open(sessionId, 'read')
  try {
    const slice = await handle.read(0, undefined)
    return {
      header: handle.header !== null && typeof handle.header === 'object' ? handle.header : {},
      events: Array.isArray(slice.events) ? slice.events : [],
    }
  } finally {
    try {
      await handle.close()
    } catch {
      // A close failure adds nothing to a read that already succeeded.
    }
  }
}

async function docsIndex(payload) {
  const sessionId = requireSession(payload)
  const force = payload.force === true
  const cached = docCache.get(sessionId)
  if (!force && cached !== undefined && now() - cached.at < DOC_CACHE_MS) return cached.value

  const { header, events } = await readSessionEvents(sessionId)
  const cwd = typeof header.cwd === 'string' ? header.cwd : ''
  const calls = new Map()
  const files = new Map()

  const record = (abs, hit) => {
    if (abs === null) return
    let row = files.get(abs)
    if (row === undefined) {
      row = { path: abs, firstTurn: hit.turn, lastTurn: hit.turn, turns: [], writes: 0, sources: [], tools: [] }
      files.set(abs, row)
    }
    row.writes += 1
    row.firstTurn = Math.min(row.firstTurn, hit.turn)
    row.lastTurn = Math.max(row.lastTurn, hit.turn)
    if (!row.turns.includes(hit.turn)) row.turns.push(hit.turn)
    if (!row.sources.includes(hit.source)) row.sources.push(hit.source)
    if (hit.tool !== '' && !row.tools.includes(hit.tool)) row.tools.push(hit.tool)
  }

  let currentTurn = 0
  for (const event of events) {
    if (event === null || typeof event !== 'object') continue
    // Every stored event is an envelope: `{ type, seq, time, data }`, and the
    // payload per type lives under `data` (SessionEventMap in dsh-session).
    const data = event.data !== null && typeof event.data === 'object' ? event.data : null
    if (data === null) continue
    const type = event.type
    if (type === 'turn/start') {
      const turn = Number(data.turn)
      if (Number.isSafeInteger(turn)) currentTurn = turn
      continue
    }
    if (type === 'tool/ptc-dispatch') {
      // A sub-call bridged out of `run_code`: name, normalized arguments and
      // the outcome all live on this one event, so no pairing is needed. It
      // carries no turn, so the running turn counter supplies it.
      if (!DOC_TOOL_NAMES.has(data.name)) continue
      if (data.isError === true) continue
      if (data.error !== undefined && data.error !== null) continue
      const meta = data.meta !== null && typeof data.meta === 'object' ? data.meta : null
      const fromMeta = meta !== null && typeof meta.path === 'string' && meta.path !== '' ? meta.path : null
      const raw = fromMeta !== null ? fromMeta : docPathFromCall(data.name, data.arguments)
      record(absoluteOf(cwd, raw), { turn: currentTurn, source: 'tool', tool: data.name })
      continue
    }
    if (type === 'tool/call') {
      if (typeof data.callId === 'string') {
        calls.set(data.callId, {
          turn: Number(data.turn) || 0,
          name: String(data.name === undefined ? '' : data.name),
          args: data.arguments,
        })
      }
      continue
    }
    if (type === 'tool/result') {
      const message = data.message !== null && typeof data.message === 'object' ? data.message : null
      const callId = message !== null && typeof message.toolCallId === 'string' ? message.toolCallId : null
      if (callId === null) continue
      const call = calls.get(callId)
      if (call === undefined) continue
      calls.delete(callId)
      if (data.error !== undefined && data.error !== null) continue
      if (message.isError === true) continue
      // `meta.path` alone is NOT evidence of authorship: the read tool reports
      // the path it read, with offset and lines beside it. Only a mutation tool
      // may contribute, and meta.path is used merely as the most accurate path.
      if (!DOC_TOOL_NAMES.has(call.name)) continue
      const meta = data.meta !== null && typeof data.meta === 'object' ? data.meta : null
      const fromMeta = meta !== null && typeof meta.path === 'string' && meta.path !== '' ? meta.path : null
      const raw = fromMeta !== null ? fromMeta : docPathFromCall(call.name, call.args)
      record(absoluteOf(cwd, raw), { turn: call.turn, source: 'tool', tool: call.name })
      continue
    }
    if (type === 'deliverables/presented') {
      const list = Array.isArray(data.files) ? data.files : []
      for (const entry of list) {
        if (entry === null || typeof entry !== 'object') continue
        const raw = typeof entry.path === 'string' ? entry.path
          : typeof entry.file_path === 'string' ? entry.file_path
            : null
        record(absoluteOf(cwd, raw), { turn: Number(data.turn) || 0, source: 'present', tool: '' })
      }
    }
  }

  const rows = await Promise.all(Array.from(files.values()).map(async row => {
    const inside = cwd !== '' && (row.path === cwd || row.path.startsWith(cwd + path.sep))
    const rel = inside ? (path.relative(cwd, row.path) || path.basename(row.path)) : row.path
    let exists = false
    try {
      const info = await stat(row.path)
      exists = info.isFile()
    } catch {
      exists = false
    }
    return {
      path: row.path,
      rel,
      name: path.basename(row.path),
      dir: path.dirname(rel),
      kind: kindOfDoc(row.path),
      exists,
      firstTurn: row.firstTurn,
      lastTurn: row.lastTurn,
      turns: row.turns.slice().sort((a, b) => a - b),
      writes: row.writes,
      sources: row.sources,
      tools: row.tools,
    }
  }))

  rows.sort((a, b) => (b.lastTurn - a.lastTurn) || (b.writes - a.writes) || a.rel.localeCompare(b.rel))
  const value = {
    sessionId,
    cwd,
    total: rows.length,
    docCount: rows.filter(row => row.kind === 'doc').length,
    files: rows,
    scannedAt: now(),
  }
  docCache.set(sessionId, { at: now(), value })
  return value
}

/** Endpoints of the `/api/sidecar` route; each returns its value or throws. */
const endpoints = {
  async health() {
    return { plugin: name, children: children.size, running: running.size }
  },

  async list(payload) {
    const sessionId = requireSession(payload)
    const state = await loadSession(sessionId)
    return { sessionId, marks: publicMarks(state) }
  },

  async create(payload) {
    const sessionId = requireSession(payload)
    const quote = String((payload && payload.quote) || '').trim()
    if (quote.length === 0) throw new Error('quote is required')
    const state = await loadSession(sessionId)
    const clipped = quote.slice(0, 4000)
    const mark = {
      id: `fm-${crypto.randomUUID()}`,
      kind: payload.kind === 'question' ? 'question' : 'note',
      quote: clipped,
      quoteHash: hashQuote(clipped),
      quoteLen: flatLength(clipped),
      prefix: String(payload.prefix || '').slice(0, 400),
      suffix: String(payload.suffix || '').slice(0, 400),
      turn: Number.isSafeInteger(payload.turn) ? payload.turn : null,
      note: String(payload.note || '').slice(0, 4000),
      status: payload.kind === 'question' ? 'open' : 'noted',
      thread: [],
      sidecarSessionId: '',
      createdAt: now(),
      updatedAt: now(),
    }
    state.marks.push(mark)
    await saveSession(sessionId, state)
    return { mark: withLive(mark) }
  },

  async update(payload) {
    const sessionId = requireSession(payload)
    const state = await loadSession(sessionId)
    const mark = requireMark(state, String((payload && payload.id) || ''))
    if (typeof payload.note === 'string') mark.note = payload.note.slice(0, 4000)
    if (payload.kind === 'note' || payload.kind === 'question') mark.kind = payload.kind
    mark.updatedAt = now()
    await saveSession(sessionId, state)
    return { mark: withLive(mark) }
  },

  async delete(payload) {
    const sessionId = requireSession(payload)
    const state = await loadSession(sessionId)
    const id = String((payload && payload.id) || '')
    const before = state.marks.length
    state.marks = state.marks.filter(row => row.id !== id)
    if (state.marks.length === before) throw new Error(`mark "${id}" was not found`)
    cancelRunning(id, '这条标记被删除了')
    closeLive(id)
    await saveSession(sessionId, state)
    return { deleted: id }
  },

  async ask(payload) {
    const sessionId = requireSession(payload)
    const markId = String((payload && payload.id) || '')
    const question = String((payload && payload.question) || '').trim()
    if (question.length === 0) throw new Error('question is required')
    const parent = pluginCtx.agents.get(sessionId)
    if (parent === undefined) throw new Error('这个会话没有在主机侧打开，无法启动侧车子会话')

    const state = await loadSession(sessionId)
    const mark = requireMark(state, markId)
    if (running.has(markId)) {
      throw new Error('这条追问还在回答中，先等它结束或点停止')
    }
    mark.kind = 'question'
    mark.thread.push({ role: 'user', text: question.slice(0, 4000), at: now() })
    mark.thread = mark.thread.slice(-MAX_THREAD)
    mark.status = 'running'
    mark.updatedAt = now()
    // Record the route this answer will actually use, so the card can show
    // whether the side channel is really following the main session.
    const route = childOptions(parent)
    mark.route = route.provider === undefined || route.model === undefined
      ? null
      : {
        provider: route.provider,
        model: route.model,
        reasoningEffort: typeof route.reasoningEffort === 'string' ? route.reasoningEffort : null,
      }
    await saveSession(sessionId, state)

    const ticket = makeTicket()
    running.set(markId, ticket)
    // Allocate before queueing so a stream opened right after this response
    // always finds an entry instead of racing the child-turn setup.
    live.set(markId, { text: '', thinking: '', listeners: new Set() })
    void enqueue(sessionId, () => runAsk(sessionId, markId, question, parent, ticket))
    return { mark: withLive(mark) }
  },

  async cancel(payload) {
    const markId = String((payload && payload.id) || '')
    if (markId.length === 0) throw new Error('id is required')
    const stopped = cancelRunning(markId, '已手动停止')
    if (!stopped) throw new Error('这条追问已经不在回答中')
    return { canceled: markId }
  },

  async docs(payload) {
    return docsIndex(payload)
  },

  async clear(payload) {
    const sessionId = requireSession(payload)
    const state = await loadSession(sessionId)
    for (const mark of state.marks) {
      if (mark.status === 'running') cancelRunning(mark.id, '全部标记被清空')
    }
    state.marks = []
    await saveSession(sessionId, state)
    return { cleared: true }
  },
}

/**
 * One dispatcher for the whole route. The result envelope is always
 * `{ok:true,value}` or `{ok:false,error}`; a failure never escapes as a thrown
 * exception, so the browser always gets parseable JSON.
 */
async function dispatch(op, payload) {
  const route = endpoints[op]
  if (route === undefined) {
    return { ok: false, error: { code: 'not_found', message: `unknown operation "${op}"`, details: {} } }
  }
  try {
    const value = await route(payload && typeof payload === 'object' ? payload : {})
    return { ok: true, value }
  } catch (error) {
    return { ok: false, error: { code: 'sidecar_failed', message: messageOf(error), details: {} } }
  }
}

function jsonResponse(body, status = 200) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json', 'cache-control': 'no-store' },
  })
}

/**
 * Serve one POST: `{ op, payload }` in, envelope out. The carrier has already
 * authenticated the browser before this runs.
 */
async function serveFetch(request) {
  if (request.method !== 'POST') {
    return jsonResponse({ ok: false, error: { code: 'method_not_allowed', message: 'use POST', details: {} } }, 405)
  }
  let body
  try {
    body = await request.json()
  } catch {
    return jsonResponse({ ok: false, error: { code: 'bad_request', message: 'body is not JSON', details: {} } }, 400)
  }
  const op = body !== null && typeof body === 'object' && typeof body.op === 'string' ? body.op : ''
  const payload = body !== null && typeof body === 'object' && body.payload !== null && typeof body.payload === 'object' ? body.payload : {}
  return jsonResponse(await dispatch(op, payload))
}

/**
 * Serve one GET as server-sent events: a snapshot of the text already produced,
 * then one `delta` per token batch, then `done`. The rail falls back to polling
 * when a stream cannot be opened, so this route never has to be perfect.
 */
function serveStream(request) {
  let markId = ''
  try {
    markId = new URL(request.url).searchParams.get('markId') || ''
  } catch {
    markId = ''
  }
  let attached = null
  const stream = new ReadableStream({
    start(controller) {
      const entry = markId === '' ? undefined : live.get(markId)
      if (entry === undefined) {
        controller.enqueue(sseChunk('done', {}))
        controller.close()
        return
      }
      controller.enqueue(sseChunk('snapshot', { text: entry.text, thinking: entry.thinking || '' }))
      attached = event => {
        try {
          controller.enqueue(sseChunk(event.type, event.data))
          if (event.type === 'done') controller.close()
        } catch {
          // The browser walked away mid-frame.
          entry.listeners.delete(attached)
        }
      }
      entry.listeners.add(attached)
      request.signal.addEventListener('abort', () => {
        if (attached !== null) entry.listeners.delete(attached)
      }, { once: true })
    },
    cancel() {
      const entry = live.get(markId)
      if (entry !== undefined && attached !== null) entry.listeners.delete(attached)
    },
  })
  return new Response(stream, {
    headers: {
      'content-type': 'text/event-stream; charset=utf-8',
      'cache-control': 'no-store',
    },
  })
}

export function apply(ctx) {
  pluginCtx = ctx
  ctx.effect(() => {
    const disposeRoute = ctx.connection.fetch.register({
      path: ROUTE,
      methods: ['POST'],
      requestBody: 'buffered',
      fetch: serveFetch,
    })
    // A second exact route: the rail reads live text as server-sent events so
    // tokens land as they are produced instead of on the next poll tick.
    const disposeStream = ctx.connection.fetch.register({
      path: STREAM_ROUTE,
      methods: ['GET'],
      requestBody: 'buffered',
      fetch: serveStream,
    })
    return () => {
      for (const markId of Array.from(running.keys())) cancelRunning(markId, '插件已卸载')
      Promise.resolve()
        .then(() => disposeRoute())
        .then(() => disposeStream())
        .catch(() => {
          // The channel may already be gone.
        })
      for (const handle of handles) {
        try {
          void handle.dispose()
        } catch {
          // best effort
        }
      }
      handles.clear()
      children.clear()
      for (const markId of Array.from(live.keys())) closeLive(markId)
      running.clear()
      contextCache.clear()
      docCache.clear()
    }
  }, 'sidecar: /api/sidecar route')
}
