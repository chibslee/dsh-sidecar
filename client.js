/**
 * Follow-up marks and side-channel questions, Client half.
 *
 * Four contributions, each on a seat that already exists:
 * - the `asks` key of `conversation.chat.text-interaction` (the selection bar),
 * - the `dsh-sidecar` tab type in the right Sidebar, whose body lists this
 *   Session's marks,
 * - one Session-header button that opens that tab,
 * - a painter that highlights already-marked passages in the conversation.
 *
 * The right Sidebar keeps a layout record, not an opener's parameters, so the
 * body reads marks by the Session the seat is bound to rather than by anything
 * passed at open time.
 */
window.__ModuleLoader__.load({
  id: 'dsh-sidecar',
  factory(require) {
    const React = require('react')
    const { useCallback, useEffect, useMemo, useRef, useState } = React
    const h = React.createElement

    const KIND = 'asks'
    const TYPE_ID = 'dsh-sidecar'
    const RAIL_TITLE = '追问与标记'
    const SCROLL_ROOT = '[data-conversation-scroll]'
    const HIGHLIGHT_NAME = 'dsh-fu-mark'
    const ACTIVE_HIGHLIGHT = 'dsh-fu-active'
    const HIGHLIGHT_STYLE_ID = 'dsh-sidecar-highlight-style'
    const HIGHLIGHT_STYLE = `
::highlight(${HIGHLIGHT_NAME}) { background-color: rgba(94, 160, 240, .30); }
::highlight(${ACTIVE_HIGHLIGHT}) { background-color: rgba(58, 122, 214, .52); }
`

    /** The Connection client, captured at apply time; null until then. */
    const ROUTE = '/api/sidecar'
    const STREAM_ROUTE = '/api/sidecar-stream'

    /** Last Session that opened the rail; a fallback when a body has no bound id yet. */
    let lastSessionId = ''

    const cache = new Map()
    const inflight = new Map()
    const listeners = new Set()

    function notify() {
      for (const listener of Array.from(listeners)) {
        try {
          listener()
        } catch (error) {
          console.error('sidecar: listener failed', error)
        }
      }
    }

    function subscribe(listener) {
      listeners.add(listener)
      return () => {
        listeners.delete(listener)
      }
    }

    /**
     * One call over the plugin's authenticated exact fetch route. The browser
     * cookie already rides along, and the Host fence rejects anything without it.
     */
    const REQUEST_TIMEOUT_MS = 8000

    /**
     * A request that never settles would pin this session's inflight slot forever
     * and freeze the rail on stale state, so every call is bounded.
     */
    async function call(op, payload, signal) {
      const controller = new AbortController()
      const timer = window.setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS)
      const external = signal !== undefined && signal !== null
      const forward = () => controller.abort()
      if (external) signal.addEventListener('abort', forward)
      try {
        let response
        try {
          response = await fetch(ROUTE, {
            method: 'POST',
            credentials: 'same-origin',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({ op, payload: payload ?? {} }),
            signal: controller.signal,
          })
        } catch (error) {
          if (error !== null && typeof error === 'object' && error.name === 'AbortError') {
            if (external && signal.aborted === true) throw error
            throw new Error('连接主机失败：主机 ' + REQUEST_TIMEOUT_MS / 1000 + ' 秒没有响应')
          }
          const message = error instanceof Error ? error.message : String(error)
          console.error('[dsh-sidecar] ' + op + ' request failed:', error)
          throw new Error('连接主机失败：' + message)
        }
        if (response.status === 401) throw new Error('这个页面没有通过主机认证，请刷新页面')
        if (!response.ok) throw new Error('主机返回 HTTP ' + response.status)
        const result = await response.json()
        if (result === undefined || result === null) throw new Error('主机没有返回结果')
        if (result.ok !== true) {
          const failure = result.error
          throw new Error(failure && failure.message ? failure.message : '调用失败')
        }
        return result.value
      } finally {
        window.clearTimeout(timer)
        if (external) signal.removeEventListener('abort', forward)
      }
    }

    const RETRY_DELAYS = [400, 900]

    /** Retry only transport failures; a host-side business error is final. */
    async function callWithRetry(op, payload, signal) {
      let attempt = 0
      for (;;) {
        try {
          return await call(op, payload, signal)
        } catch (error) {
          const retriable =
            error instanceof Error && error.message.indexOf('连接主机失败：') === 0
          const aborted = signal !== undefined && signal !== null && signal.aborted === true
          if (!retriable || aborted || attempt >= RETRY_DELAYS.length) throw error
          await new Promise(resolve => {
            window.setTimeout(resolve, RETRY_DELAYS[attempt])
          })
          attempt += 1
        }
      }
    }

    function loadMarks(sessionId, force) {
      if (!sessionId) return Promise.resolve([])
      if (force !== true && cache.has(sessionId)) return Promise.resolve(cache.get(sessionId))
      const running = inflight.get(sessionId)
      if (running !== undefined) return running
      const task = callWithRetry('list', { sessionId })
        .then(value => {
          const marks = value && Array.isArray(value.marks) ? value.marks : []
          cache.set(sessionId, marks)
          return marks
        })
        .finally(() => {
          inflight.delete(sessionId)
        })
      inflight.set(sessionId, task)
      return task
    }

    function marksOf(sessionId) {
      return cache.get(sessionId) || []
    }

    function useMarks(sessionId) {
      const [marks, setMarks] = useState(() => marksOf(sessionId))
      const [error, setError] = useState('')
      const [liveText, setLiveText] = useState({})
      const [liveThinking, setLiveThinking] = useState({})

      const refresh = useCallback(async () => {
        if (!sessionId) return
        try {
          const next = await loadMarks(sessionId, true)
          setMarks(next)
          setError('')
        } catch (failure) {
          setError(failure && failure.message ? failure.message : String(failure))
        }
      }, [sessionId])

      useEffect(() => {
        if (!sessionId) return undefined
        let alive = true
        setMarks(marksOf(sessionId))
        let failures = 0
        const pull = () => {
          loadMarks(sessionId, true)
            .then(next => {
              if (!alive) return
              failures = 0
              setMarks(next)
              setError('')
            })
            .catch(failure => {
              if (!alive) return
              failures += 1
              // A single dropped poll is noise, not a state worth painting red.
              if (failures < 3) return
              setError(failure && failure.message ? failure.message : String(failure))
            })
        }
        pull()
        const off = subscribe(pull)
        const timer = window.setInterval(() => {
          if (marksOf(sessionId).some(mark => mark.status === 'running')) pull()
        }, 900)
        return () => {
          alive = false
          off()
          window.clearInterval(timer)
        }
      }, [sessionId])

      // Tokens arrive over SSE; the rail still polls, so a dead stream only
      // costs smoothness and never the answer itself.
      const runningKey = marks
        .filter(mark => mark.status === 'running')
        .map(mark => mark.id)
        .sort()
        .join(',')

      useEffect(() => {
        if (!sessionId || runningKey === '') return undefined
        const ids = runningKey.split(',')
        const sources = []
        const buffers = new Map()
        const thinkBuffers = new Map()
        let timer = null
        const flush = () => {
          timer = null
          if (buffers.size > 0) {
            const batch = new Map(buffers)
            buffers.clear()
            setLiveText(previous => {
              const next = { ...previous }
              for (const [id, text] of batch) next[id] = (next[id] || '') + text
              return next
            })
          }
          if (thinkBuffers.size > 0) {
            const batch = new Map(thinkBuffers)
            thinkBuffers.clear()
            setLiveThinking(previous => {
              const next = { ...previous }
              for (const [id, text] of batch) next[id] = (next[id] || '') + text
              return next
            })
          }
        }
        const schedule = () => {
          if (timer === null) timer = window.setTimeout(flush, 60)
        }
        for (const id of ids) {
          let source
          try {
            source = new EventSource(
              STREAM_ROUTE +
                '?sessionId=' + encodeURIComponent(sessionId) +
                '&markId=' + encodeURIComponent(id),
            )
          } catch {
            continue
          }
          source.addEventListener('snapshot', event => {
            try {
              const data = JSON.parse(event.data)
              setLiveText(previous => ({ ...previous, [id]: typeof data.text === 'string' ? data.text : '' }))
              setLiveThinking(previous => ({ ...previous, [id]: typeof data.thinking === 'string' ? data.thinking : '' }))
            } catch {
              // Ignore a malformed frame; polling still covers the answer.
            }
          })
          source.addEventListener('delta', event => {
            try {
              const data = JSON.parse(event.data)
              if (typeof data.text !== 'string' || data.text === '') return
              buffers.set(id, (buffers.get(id) || '') + data.text)
              schedule()
            } catch {
              // Same as above.
            }
          })
          source.addEventListener('thinking', event => {
            try {
              const data = JSON.parse(event.data)
              if (typeof data.text !== 'string' || data.text === '') return
              thinkBuffers.set(id, (thinkBuffers.get(id) || '') + data.text)
              schedule()
            } catch {
              // Same as above.
            }
          })
          source.addEventListener('done', () => {
            source.close()
            flush()
            void refresh()
          })
          source.onerror = () => {
            source.close()
          }
          sources.push(source)
        }
        return () => {
          if (timer !== null) window.clearTimeout(timer)
          for (const source of sources) source.close()
        }
      }, [sessionId, runningKey, refresh])

      return { marks, error, refresh, liveText, liveThinking }
    }

    /** Read the context around the live selection; the gesture itself hands over text only. */
    function readSelectionContext(quote) {
      try {
        const selection = window.getSelection()
        if (!selection || selection.rangeCount === 0) return {}
        const range = selection.getRangeAt(0)
        const start = range.startContainer
        const element = start && start.nodeType === 1 ? start : start && start.parentElement
        let row = element
        while (row && row !== document.body && !(row.hasAttribute && row.hasAttribute('data-chat-turn'))) {
          row = row.parentElement
        }
        const hasRow = Boolean(row && row.hasAttribute && row.hasAttribute('data-chat-turn'))
        const source = hasRow ? row : element
        const text = source && typeof source.textContent === 'string' ? source.textContent : ''
        const turn = hasRow ? Number(row.getAttribute('data-chat-turn')) : undefined
        const index = text.indexOf(quote)
        if (index < 0) return Number.isSafeInteger(turn) ? { turn } : {}
        return {
          prefix: text.slice(Math.max(0, index - 60), index),
          suffix: text.slice(index + quote.length, index + quote.length + 60),
          ...(Number.isSafeInteger(turn) ? { turn } : {}),
        }
      } catch {
        return {}
      }
    }

    function normalize(value) {
      return String(value || '').replace(/\s+/g, '')
    }

    /**
     * A whitespace-free copy of the rendered conversation plus, for every kept
     * character, the text node and offset it came from. Offsets survive the
     * whitespace folding, which is what makes a quote match a passage that the
     * renderer wrapped across several nodes.
     */
    function textBuffer(root) {
      const nodes = []
      const chars = []
      const walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT, {
        acceptNode(node) {
          const value = node.nodeValue
          if (!value) return NodeFilter.FILTER_REJECT
          const parent = node.parentElement
          if (parent !== null && parent.closest('[data-text-interaction-exclude]') !== null) {
            return NodeFilter.FILTER_REJECT
          }
          return NodeFilter.FILTER_ACCEPT
        },
      })
      let node = walker.nextNode()
      while (node !== null) {
        const value = node.nodeValue
        for (let index = 0; index < value.length; index += 1) {
          const char = value[index]
          if (/\s/.test(char)) continue
          nodes.push({ node, offset: index })
          chars.push(char)
        }
        node = walker.nextNode()
      }
      return { text: chars.join(''), nodes }
    }

    /** Turn one match in the folded buffer back into a live DOM Range. */
    function rangeAt(buffer, start, length) {
      const head = buffer.nodes[start]
      const tail = buffer.nodes[start + length - 1]
      if (head === undefined || tail === undefined) return null
      try {
        const range = document.createRange()
        range.setStart(head.node, head.offset)
        range.setEnd(tail.node, tail.offset + 1)
        return range
      } catch {
        return null
      }
    }

    /** Locate one mark in the rendered conversation; the needle is a quote prefix. */
    function locate(mark, buffer) {
      const quote = normalize(mark.quote)
      if (quote.length < 4) return null
      const needle = quote.slice(0, 32)
      let from = 0
      let fallback = null
      while (from <= buffer.text.length - needle.length) {
        const index = buffer.text.indexOf(needle, from)
        if (index < 0) break
        const length = Math.min(quote.length, buffer.text.length - index)
        const range = rangeAt(buffer, index, length)
        if (range !== null) {
          const span = buffer.text.slice(index, index + length)
          const exact = length === quote.length && span === quote
          if (exact) return { range, exact: true, index }
          if (fallback === null) fallback = { range, exact: false, index }
        }
        from = index + 1
      }
      return fallback
    }

    async function sha256Hex(text) {
      try {
        if (!window.crypto || !window.crypto.subtle) return ''
        const bytes = new TextEncoder().encode(text)
        const digest = await window.crypto.subtle.digest('SHA-256', bytes)
        return Array.from(new Uint8Array(digest)).map(byte => byte.toString(16).padStart(2, '0')).join('')
      } catch {
        return ''
      }
    }

    /**
     * Compare what the page shows now with what was marked. The hash covers the
     * collapsed text, so reflow and re-wrapping stay "same", while an edited or
     * re-punctuated message reads as "drifted".
     */
    async function verify(mark, range) {
      const stored = typeof mark.quoteHash === 'string' ? mark.quoteHash : ''
      if (stored === '') return 'unknown'
      const actual = await sha256Hex(normalize(range.toString()))
      if (actual === '') return 'unknown'
      return actual === stored ? 'same' : 'drifted'
    }

    function highlightSupported() {
      return typeof window.Highlight === 'function' && window.CSS !== undefined && window.CSS.highlights !== undefined
    }

    function ensureHighlightStyle() {
      if (document.getElementById(HIGHLIGHT_STYLE_ID) !== null) return
      const style = document.createElement('style')
      style.id = HIGHLIGHT_STYLE_ID
      style.textContent = HIGHLIGHT_STYLE
      document.head.appendChild(style)
    }

    function dropHighlightStyle() {
      const style = document.getElementById(HIGHLIGHT_STYLE_ID)
      if (style !== null) style.remove()
    }

    /** Which painter currently owns the shared highlight name. */
    let highlightOwner = null

    const painters = new Map()

    /**
     * Paint this Session's marks into the conversation. Uses the CSS Custom
     * Highlight API, which paints ranges without touching the host's DOM — no
     * wrapping spans, no attributes, nothing the Chat renderer could trip on.
     */
    function attachPainter(sessionId) {
      if (!sessionId) return () => {}
      if (!highlightSupported()) return () => {}
      const existing = painters.get(sessionId)
      if (existing !== undefined) {
        existing.refs += 1
        return () => detachPainter(sessionId)
      }

      const owner = { refs: 1 }
      painters.set(sessionId, owner)
      ensureHighlightStyle()

      let timer = 0
      let disposed = false

      const paint = () => {
        if (disposed || !highlightSupported()) return
        const root = document.querySelector(SCROLL_ROOT)
        if (root === null) return
        const marks = marksOf(sessionId)
        let highlight = null
        try {
          if (marks.length > 0) {
            const buffer = textBuffer(root)
            const ranges = []
            for (const mark of marks) {
              const found = locate(mark, buffer)
              if (found !== null) ranges.push(found.range)
            }
            if (ranges.length > 0) highlight = new window.Highlight(...ranges)
          }
          if (highlight === null) {
            if (highlightOwner === owner) {
              window.CSS.highlights.delete(HIGHLIGHT_NAME)
              highlightOwner = null
            }
            return
          }
          window.CSS.highlights.set(HIGHLIGHT_NAME, highlight)
          highlightOwner = owner
        } catch (error) {
          console.error('sidecar: cannot paint highlights', error)
        }
      }

      const schedule = () => {
        if (disposed) return
        if (timer !== 0) window.clearTimeout(timer)
        timer = window.setTimeout(() => {
          timer = 0
          paint()
        }, 160)
      }

      const root = document.querySelector(SCROLL_ROOT)
      const observer = root === null || typeof window.MutationObserver !== 'function'
        ? null
        : new window.MutationObserver(schedule)
      if (observer !== null && root !== null) {
        observer.observe(root, { childList: true, subtree: true, characterData: true })
      }
      const onScroll = () => schedule()
      window.addEventListener('scroll', onScroll, { capture: true, passive: true })

      loadMarks(sessionId, false).then(() => schedule()).catch(() => {})
      const offMarks = subscribe(schedule)
      schedule()

      owner.cleanup = () => {
        disposed = true
        if (timer !== 0) window.clearTimeout(timer)
        offMarks()
        window.removeEventListener('scroll', onScroll, { capture: true })
        if (observer !== null) observer.disconnect()
        if (highlightOwner === owner) {
          try {
            window.CSS.highlights.delete(HIGHLIGHT_NAME)
          } catch {
            // The highlight registry may already be gone on navigation.
          }
          highlightOwner = null
        }
      }

      return () => detachPainter(sessionId)
    }

    function detachPainter(sessionId) {
      const owner = painters.get(sessionId)
      if (owner === undefined) return
      owner.refs -= 1
      if (owner.refs > 0) return
      painters.delete(sessionId)
      if (typeof owner.cleanup === 'function') owner.cleanup()
      if (painters.size === 0) dropHighlightStyle()
    }

    /** Flash the located passage, then let the steady highlight take over again. */
    function flashActive(range) {
      if (!highlightSupported()) return
      try {
        ensureHighlightStyle()
        window.CSS.highlights.set(ACTIVE_HIGHLIGHT, new window.Highlight(range))
        window.setTimeout(() => {
          try {
            window.CSS.highlights.delete(ACTIVE_HIGHLIGHT)
          } catch {
            // ignore
          }
        }, 1800)
      } catch (error) {
        console.error('sidecar: cannot flash highlight', error)
      }
    }

    function usePainter(sessionId) {
      useEffect(() => {
        if (!sessionId) return undefined
        return attachPainter(sessionId)
      }, [sessionId])
    }

    function formatClock(value) {
      if (!Number.isFinite(value)) return ''
      const date = new Date(value)
      const pad = number => String(number).padStart(2, '0')
      return `${pad(date.getMonth() + 1)}-${pad(date.getDate())} ${pad(date.getHours())}:${pad(date.getMinutes())}`
    }

    const STYLE = `
.dsf-root { display: flex; flex-direction: column; height: 100%; min-height: 0; font-size: 13px; color: var(--dsw-alias-text-l1, inherit); }
.dsf-head { display: flex; align-items: center; gap: 8px; padding: 8px 10px; border-bottom: 1px solid var(--dsw-alias-border-l2, rgba(127,127,127,.22)); flex: none; }
.dsf-head-title { font-weight: 600; font-size: 13px; flex: 1; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.dsf-count { font-size: 11px; opacity: .62; }
.dsf-list { flex: 1; min-height: 0; overflow-y: auto; padding: 8px; display: flex; flex-direction: column; gap: 8px; }
.dsf-empty { opacity: .58; padding: 18px 10px; line-height: 1.6; }
.dsf-card { border: 1px solid var(--dsw-alias-border-l2, rgba(127,127,127,.24)); border-radius: 10px; padding: 10px 11px 9px; display: flex; flex-direction: column; gap: 7px; background: var(--dsw-alias-bg-l2, transparent); box-shadow: 0 1px 3px rgba(0,0,0,.08); }
.dsf-meta { display: flex; align-items: center; gap: 6px; font-size: 11px; opacity: .72; }
.dsf-badge { border-radius: 5px; padding: 0 5px; line-height: 17px; border: 1px solid currentColor; font-size: 10px; }
.dsf-route {
  font-size: 10.5px;
  line-height: 1.5;
  color: var(--dsw-alias-text-tertiary, #8f959e);
  background: rgba(127, 127, 127, 0.10);
  border-radius: 4px;
  padding: 0 5px;
  font-variant-numeric: tabular-nums;
  white-space: nowrap;
  max-width: 42%;
  overflow: hidden;
  text-overflow: ellipsis;
}

.dsf-badge-note { color: var(--dsw-alias-text-brand, #4a8fd8); }
.dsf-badge-question { color: var(--dsw-alias-text-warning, #d0a24a); }
.dsf-dot { width: 6px; height: 6px; border-radius: 50%; background: var(--dsw-alias-border-l1, #999); flex: none; }
.dsf-dot-running { background: var(--dsw-alias-text-brand, #4a8fd8); animation: dsf-pulse 1.1s ease-in-out infinite; }
.dsf-dot-answered { background: var(--dsw-alias-text-success, #4caf7d); }
.dsf-dot-failed { background: var(--dsw-alias-text-danger, #d26a6a); }
.dsf-dot-canceled { background: var(--dsw-alias-text-warning, #d0a24a); }
@keyframes dsf-pulse { 0%,100% { opacity: 1 } 50% { opacity: .3 } }
.dsf-quote { position: relative; padding: 7px 9px; margin: 0; line-height: 1.55; white-space: pre-wrap; word-break: break-word; background: var(--dsw-alias-bg-l1, rgba(127,127,127,.08)); border: 1px solid var(--dsw-alias-border-l2, rgba(127,127,127,.22)); border-radius: 7px; display: -webkit-box; -webkit-line-clamp: 4; -webkit-box-orient: vertical; overflow: hidden; cursor: pointer; }
.dsf-quote::before { content: '原文'; display: block; font-size: 10px; font-weight: 600; letter-spacing: .04em; color: var(--dsw-alias-text-brand, #4a8fd8); margin-bottom: 3px; }
.dsf-quote-open { -webkit-line-clamp: unset; display: block; }
.dsf-note { white-space: pre-wrap; word-break: break-word; line-height: 1.6; padding: 6px 9px; border-radius: 7px; background: rgba(208,162,74,.1); border: 1px solid rgba(208,162,74,.28); opacity: 1; }
.dsf-note::before { content: '我的批注'; display: block; font-size: 10px; font-weight: 600; letter-spacing: .04em; color: var(--dsw-alias-text-warning, #d0a24a); margin-bottom: 3px; }
.dsf-hint { font-size: 10px; opacity: .58; line-height: 1.5; }
.dsf-actions { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }
.dsf-btn { font: inherit; font-size: 11px; line-height: 20px; padding: 0 8px; border-radius: 5px; border: 1px solid var(--dsw-alias-border-l2, rgba(127,127,127,.3)); background: var(--dsw-alias-bg-l1, rgba(127,127,127,.06)); color: inherit; cursor: pointer; transition: background .12s ease, border-color .12s ease; }
.dsf-btn:hover { background: var(--dsw-alias-bg-l3, rgba(127,127,127,.14)); }
.dsf-btn:disabled { opacity: .45; cursor: default; }
.dsf-thread { display: flex; flex-direction: column; gap: 10px; padding: 8px 0 2px; }
.dsf-turn { display: flex; flex-direction: column; gap: 4px; }
.dsf-turn-role { font-size: 10px; opacity: .6; letter-spacing: .04em; }
.dsf-turn-text { white-space: pre-wrap; word-break: break-word; line-height: 1.6; }
.dsf-turn-user { padding: 7px 9px; border-radius: 8px 8px 8px 3px; background: var(--dsw-alias-bg-l3, rgba(127,127,127,.16)); border: 1px solid var(--dsw-alias-border-l2, rgba(127,127,127,.24)); border-left: 3px solid var(--dsw-alias-text-brand, #4a8fd8); align-self: flex-end; max-width: 92%; }
.dsf-turn-user .dsf-turn-role { color: var(--dsw-alias-text-brand, #4a8fd8); opacity: 1; font-weight: 600; }
.dsf-turn-user .dsf-turn-text { opacity: 1; color: var(--dsw-alias-text-l1, inherit); }
.dsf-turn:not(.dsf-turn-user) { padding: 1px 0 1px 9px; border-left: 2px solid var(--dsw-alias-border-l2, rgba(127,127,127,.3)); }
.dsf-turn:not(.dsf-turn-user) .dsf-turn-role { color: var(--dsw-alias-text-success, #4caf7d); opacity: 1; font-weight: 600; }
.dsf-thinking { margin: 0 0 8px; border: 1px solid var(--dsw-alias-border-l2, rgba(127,127,127,.24)); border-radius: 7px; background: var(--dsw-alias-bg-l1, rgba(127,127,127,.06)); overflow: hidden; }
.dsf-thinking summary { list-style: none; cursor: pointer; font-size: 10.5px; font-weight: 600; letter-spacing: .04em; padding: 5px 9px; color: var(--dsw-alias-text-brand, #4a8fd8); opacity: .9; }
.dsf-thinking summary::-webkit-details-marker { display: none; }
.dsf-thinking summary::before { content: '▸ '; }
.dsf-thinking[open] summary::before { content: '▾ '; }
.dsf-thinking-body { white-space: pre-wrap; word-break: break-word; line-height: 1.6; font-size: 11.5px; padding: 0 9px 8px; opacity: .72; max-height: 360px; overflow-y: auto; }
.dsf-live-status { display: inline-flex; align-items: center; gap: 5px; font-size: 10.5px; font-weight: 600; color: var(--dsw-alias-text-success, #4caf7d); margin-bottom: 6px; }
.dsf-live-status .dsf-dot { background: var(--dsw-alias-text-success, #4caf7d); animation: dsf-pulse 1.1s ease-in-out infinite; }
.dsf-live-anchor { height: 1px; }
.dsf-md { font-family: -apple-system, BlinkMacSystemFont, "SF Pro Text", "PingFang SC", "Helvetica Neue", system-ui, sans-serif; font-size: 12.5px; line-height: 1.72; letter-spacing: .005em; word-break: break-word; overflow-wrap: anywhere; }
.dsf-md > * { margin: 0; }
.dsf-md > * + * { margin-top: 7px; }
.dsf-md strong { font-weight: 640; }
.dsf-md em { font-style: italic; }
.dsf-md-h { font-weight: 640; line-height: 1.45; letter-spacing: .01em; }
.dsf-md-h1 { font-size: 14.5px; margin-top: 11px; }
.dsf-md-h2 { font-size: 13.8px; margin-top: 10px; }
.dsf-md-h3 { font-size: 13.2px; margin-top: 9px; }
.dsf-md-h4, .dsf-md-h5, .dsf-md-h6 { font-size: 12.5px; margin-top: 8px; }
.dsf-md-ul, .dsf-md-ol { padding-left: 1.4em; display: flex; flex-direction: column; gap: 3px; }
.dsf-md-li { line-height: 1.68; }
.dsf-md-code { font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, monospace; font-size: .9em; padding: 1px 4px; border-radius: 4px; background: var(--dsw-alias-bg-l3, rgba(127,127,127,.16)); }
.dsf-md-pre { padding: 8px 10px; border-radius: 7px; background: var(--dsw-alias-bg-l2, rgba(127,127,127,.11)); border: 1px solid var(--dsw-alias-border-l1, rgba(127,127,127,.18)); overflow-x: auto; }
.dsf-md-pre code { font-family: ui-monospace, SFMono-Regular, "SF Mono", Menlo, monospace; font-size: 11.3px; line-height: 1.6; white-space: pre; background: none; padding: 0; }
.dsf-md-quote { padding: 1px 0 1px 9px; border-left: 2px solid var(--dsw-alias-border-l3, rgba(127,127,127,.42)); opacity: .88; }
.dsf-md-hr { border: none; border-top: 1px solid var(--dsw-alias-border-l1, rgba(127,127,127,.24)); }
.dsf-md-table { border-collapse: collapse; font-size: 11.6px; display: block; max-width: 100%; overflow-x: auto; }
.dsf-md-table th, .dsf-md-table td { border: 1px solid var(--dsw-alias-border-l2, rgba(127,127,127,.26)); padding: 3px 8px; text-align: left; vertical-align: top; }
.dsf-md-table th { background: var(--dsw-alias-bg-l2, rgba(127,127,127,.13)); font-weight: 640; }
.dsf-md a { color: var(--dsw-alias-text-brand, #4a8fd8); text-decoration: none; border-bottom: 1px solid transparent; }
.dsf-md a:hover { border-bottom-color: currentColor; }
.dsf-compose { display: flex; flex-direction: column; gap: 5px; padding-top: 6px; border-top: 1px dashed var(--dsw-alias-border-l2, rgba(127,127,127,.22)); margin-top: 2px; }
.dsf-input { font: inherit; font-size: 12px; line-height: 1.5; width: 100%; box-sizing: border-box; resize: vertical; min-height: 52px; padding: 6px 7px; border-radius: 6px; border: 1px solid var(--dsw-alias-border-l2, rgba(127,127,127,.35)); background: var(--dsw-alias-bg-l1, transparent); color: inherit; }
.dsf-input:focus { outline: 1px solid var(--dsw-alias-text-brand, #4a8fd8); outline-offset: -1px; }
.dsf-error { color: var(--dsw-alias-text-danger, #d26a6a); font-size: 11px; line-height: 1.5; }
.dsf-toast { position: sticky; bottom: 0; margin: 0 8px 8px; padding: 5px 8px; border-radius: 6px; font-size: 11px; background: var(--dsw-alias-bg-l3, rgba(127,127,127,.18)); }
.dsf-bar { display: flex; align-items: center; gap: 6px; padding: 4px 6px; border-radius: 8px; background: var(--dsw-alias-bg-l1, #1f1f1f); border: 1px solid var(--dsw-alias-border-l2, rgba(127,127,127,.3)); box-shadow: 0 6px 18px rgba(0,0,0,.28); max-width: 340px; }
.dsf-bar-col { flex-direction: column; align-items: stretch; }
.dsf-bar-btn { font: inherit; font-size: 12px; line-height: 22px; padding: 0 8px; border-radius: 6px; border: none; background: transparent; color: inherit; cursor: pointer; white-space: nowrap; }
.dsf-bar-btn:hover { background: var(--dsw-alias-bg-l3, rgba(127,127,127,.2)); }
.dsf-bar-primary { background: var(--dsw-alias-bg-brand, rgba(74,143,216,.22)); }
.dsf-hbtn { display: inline-flex; align-items: center; gap: 4px; height: 24px; padding: 0 7px; border-radius: 6px; border: 1px solid transparent; background: transparent; color: inherit; font: inherit; font-size: 12px; cursor: pointer; opacity: .82; }
.dsf-hbtn:hover { opacity: 1; background: var(--dsw-alias-bg-l3, rgba(127,127,127,.16)); }
.dsf-hbtns { display: inline-flex; align-items: center; gap: 2px; }
.dsf-btn-ghost { background: transparent; border-color: transparent; opacity: .72; }
.dsf-btn-ghost:hover { opacity: 1; }
.dsf-docs { display: flex; flex-direction: column; height: 100%; min-height: 0; }
.dsf-docs-head { display: flex; align-items: center; justify-content: space-between; gap: 6px; padding: 8px 8px 4px; }
.dsf-docs-count { font-size: 11px; opacity: .7; }
.dsf-docs-tools { display: flex; flex-direction: column; gap: 5px; padding: 0 8px 6px; }
.dsf-docs-tools .dsf-input { min-height: 0; height: 26px; padding: 2px 7px; resize: none; }
.dsf-seg { display: inline-flex; gap: 2px; }
.dsf-segbtn { font: inherit; font-size: 11px; line-height: 20px; padding: 0 8px; border-radius: 5px; border: 1px solid transparent; background: transparent; color: inherit; cursor: pointer; opacity: .66; }
.dsf-segbtn.is-on { opacity: 1; background: var(--dsw-alias-bg-l3, rgba(127,127,127,.18)); }
.dsf-docs-list { flex: 1 1 auto; min-height: 0; overflow-y: auto; display: flex; flex-direction: column; gap: 1px; padding: 0 6px 10px; }
.dsf-doc { display: flex; align-items: flex-start; justify-content: space-between; gap: 8px; width: 100%; box-sizing: border-box; padding: 5px 6px; border-radius: 6px; border: none; background: transparent; color: inherit; font: inherit; text-align: left; cursor: pointer; }
.dsf-doc:hover { background: var(--dsw-alias-bg-l3, rgba(127,127,127,.14)); }
.dsf-doc.is-missing { opacity: .48; }
.dsf-doc-main { display: flex; flex-direction: column; gap: 1px; min-width: 0; }
.dsf-doc-name { font-size: 12px; line-height: 1.4; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.dsf-doc-dir { font-size: 10px; line-height: 1.4; opacity: .55; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.dsf-doc-meta { display: flex; flex-direction: column; align-items: flex-end; gap: 1px; font-size: 10px; opacity: .58; white-space: nowrap; flex: none; }
.dsf-doc-gone { color: var(--dsw-alias-text-danger, #d26a6a); }
.dsf-turnbtn { appearance: none; border: none; background: transparent; color: inherit; font: inherit; font-size: 10px; padding: 0 4px; margin-top: -1px; border-radius: 4px; cursor: pointer; text-decoration: none; transition: color .12s ease, background .12s ease; }
.dsf-turnbtn:hover { color: var(--dsw-alias-text-brand, #4a8fd8); background: var(--dsw-alias-bg-l3, rgba(127,127,127,.14)); }
.dsf-turn:hover { background: var(--dsw-alias-bg-l3, rgba(127,127,127,.14)); }
.dsf-empty { padding: 18px 10px; font-size: 11px; line-height: 1.6; opacity: .6; text-align: center; }
`

    function StyleTag() {
      return h('style', { 'data-dsh-sidecar': '' }, STYLE)
    }

    function statusClass(status) {
      if (status === 'running') return 'dsf-dot dsf-dot-running'
      if (status === 'answered') return 'dsf-dot dsf-dot-answered'
      if (status === 'stalled') return 'dsf-dot dsf-dot-failed'
      if (status === 'failed') return 'dsf-dot dsf-dot-failed'
      if (status === 'canceled') return 'dsf-dot dsf-dot-canceled'
      return 'dsf-dot'
    }

    /** Model shown on a question card: the side channel's route, stripped to its readable part. */
function shortRoute(route) {
  if (route === null || route === undefined || typeof route.model !== 'string' || route.model === '') return null
  const model = route.model.includes('/') ? route.model.slice(route.model.lastIndexOf('/') + 1) : route.model
  const effort = typeof route.reasoningEffort === 'string' && route.reasoningEffort !== '' ? ' · ' + route.reasoningEffort : ''
  return model + effort
}

function fullRoute(route) {
  if (route === null || route === undefined || typeof route.model !== 'string') return ''
  const provider = typeof route.provider === 'string' ? route.provider + '/' : ''
  const effort = typeof route.reasoningEffort === 'string' && route.reasoningEffort !== '' ? ' · ' + route.reasoningEffort : ''
  return provider + route.model + effort
}

function statusLabel(status) {
      if (status === 'running') return '回答中'
      if (status === 'stalled') return '已中断'
      if (status === 'failed') return '失败'
      if (status === 'canceled') return '已中止'
      return ''
    }

    function openRail(ctx, sessionId) {
      lastSessionId = sessionId || lastSessionId
      try {
        ctx.sidebarRight.openTab(KIND)
      } catch (error) {
        console.error('sidecar: cannot open rail', error)
      }
    }

    function openDocs(ctx, sessionId) {
      lastSessionId = sessionId || lastSessionId
      try {
        ctx.sidebarRight.openTab(DOCS_KIND)
      } catch (error) {
        console.error('sidecar: cannot open docs', error)
      }
    }

    /** The selection bar: one gesture, two outcomes (a local mark, or a side-channel question). */
    function SelectionBar(props) {
      const [phase, setPhase] = useState('idle')
      const [draft, setDraft] = useState('')
      const [busy, setBusy] = useState(false)
      const [error, setError] = useState('')
      const captured = useRef(null)
      const textarea = useRef(null)

      useEffect(() => {
        if (phase === 'ask' && textarea.current !== null) textarea.current.focus()
      }, [phase])

      const sessionId = props.sessionId || lastSessionId

      const grab = () => {
        if (captured.current !== null) return captured.current
        let quote = null
        try {
          quote = props.readText()
        } catch {
          quote = null
        }
        if (quote === null) return null
        const context = readSelectionContext(quote)
        captured.current = { quote, ...context }
        return captured.current
      }

      const finish = () => {
        try {
          props.clearSelection()
        } catch {
          // the surface may already be gone
        }
        props.dismiss()
      }

      const saveNote = async () => {
        const grabbed = grab()
        if (grabbed === null) {
          props.dismiss()
          return
        }
        setBusy(true)
        setError('')
        try {
          await call('create', { sessionId, kind: 'note', ...grabbed, note: '' })
          cache.delete(sessionId)
          notify()
          if (sessionId) openRail(props.client, sessionId)
          finish()
        } catch (failure) {
          setError(failure && failure.message ? failure.message : String(failure))
        } finally {
          setBusy(false)
        }
      }

      const askQuestion = async () => {
        const question = draft.trim()
        if (!question) return
        const grabbed = grab()
        if (grabbed === null) {
          props.dismiss()
          return
        }
        setBusy(true)
        setError('')
        try {
          const created = await call('create', { sessionId, kind: 'question', ...grabbed, note: '' })
          await call('ask', { sessionId, id: created.mark.id, question })
          cache.delete(sessionId)
          notify()
          if (sessionId) openRail(props.client, sessionId)
          finish()
        } catch (failure) {
          setError(failure && failure.message ? failure.message : String(failure))
        } finally {
          setBusy(false)
        }
      }

      if (phase === 'ask') {
        return h('div', { className: 'dsf-bar dsf-bar-col' },
          h(StyleTag),
          h('textarea', {
            ref: textarea,
            className: 'dsf-input',
            placeholder: '就选中的这段文字问一句…（侧车回答，不进主对话）',
            value: draft,
            onChange: event => setDraft(event.target.value),
            onKeyDown: event => {
              if (event.key === 'Enter' && (event.metaKey || event.ctrlKey)) {
                event.preventDefault()
                void askQuestion()
              }
              if (event.key === 'Escape') {
                event.preventDefault()
                props.dismiss()
              }
            },
          }),
          error ? h('div', { className: 'dsf-error' }, error) : null,
          h('div', { className: 'dsf-actions' },
            h('button', { type: 'button', className: 'dsf-bar-btn dsf-bar-primary', disabled: busy || !draft.trim(), onClick: () => void askQuestion() }, busy ? '提问中…' : '提问'),
            h('button', { type: 'button', className: 'dsf-bar-btn', onClick: () => props.dismiss() }, '取消'),
          ),
        )
      }

      return h('div', { className: 'dsf-bar' },
        h(StyleTag),
        h('button', {
          type: 'button',
          className: 'dsf-bar-btn dsf-bar-primary',
          disabled: busy,
          onPointerDown: event => event.preventDefault(),
          onClick: () => void saveNote(),
        }, busy ? '标记中…' : '标记'),
        h('button', {
          type: 'button',
          className: 'dsf-bar-btn',
          onPointerDown: event => event.preventDefault(),
          onClick: () => {
            grab()
            setPhase('ask')
          },
        }, '追问'),
        error ? h('span', { className: 'dsf-error' }, error) : null,
      )
    }

    /**
     * A deliberately small markdown reader: headings, lists, fences, quotes,
     * tables, rules, bold/italic/code/links. It builds React nodes only — never
     * an HTML string — so a model answer cannot inject markup.
     */
    function renderInline(text) {
      const source = String(text === undefined || text === null ? '' : text)
      if (source === '') return null
      const pattern = /`([^`\n]+)`|\*\*([\s\S]+?)\*\*|__([\s\S]+?)__|\*([^*\n]+)\*|\[([^\]\n]+)\]\(([^)\s]+)\)/g
      const nodes = []
      let last = 0
      let key = 0
      let match = pattern.exec(source)
      while (match !== null) {
        if (match.index > last) nodes.push(source.slice(last, match.index))
        if (match[1] !== undefined) nodes.push(h('code', { key: 'i' + key++, className: 'dsf-md-code' }, match[1]))
        else if (match[2] !== undefined) nodes.push(h('strong', { key: 'i' + key++ }, match[2]))
        else if (match[3] !== undefined) nodes.push(h('strong', { key: 'i' + key++ }, match[3]))
        else if (match[4] !== undefined) nodes.push(h('em', { key: 'i' + key++ }, match[4]))
        else if (match[5] !== undefined) nodes.push(h('a', { key: 'i' + key++, href: match[6], target: '_blank', rel: 'noreferrer' }, match[5]))
        last = match.index + match[0].length
        match = pattern.exec(source)
      }
      if (last < source.length) nodes.push(source.slice(last))
      return nodes
    }

    function renderLines(lines, keys) {
      const children = []
      lines.forEach((line, index) => {
        if (index > 0) children.push(h('br', { key: 'n' + keys.n++ }))
        const inline = renderInline(line)
        if (inline !== null) children.push(h('span', { key: 's' + keys.n++ }, inline))
      })
      return children
    }

    function renderList(items, keys) {
      if (items.length === 0) return null
      const base = items[0].indent
      const ordered = items[0].ordered
      const children = []
      let index = 0
      while (index < items.length) {
        const item = items[index]
        index += 1
        const nested = []
        while (index < items.length && items[index].indent > base) {
          nested.push(items[index])
          index += 1
        }
        const parts = [h('span', { key: 'c' + keys.n++ }, renderInline(item.text))]
        if (nested.length > 0) parts.push(renderList(nested, keys))
        children.push(h('li', { key: 'l' + keys.n++, className: 'dsf-md-li' }, parts))
      }
      return h(ordered ? 'ol' : 'ul', {
        key: 'u' + keys.n++,
        className: ordered ? 'dsf-md-ol' : 'dsf-md-ul',
      }, children)
    }

    function parseMarkdown(lines, keys) {
      const blocks = []
      let index = 0
      while (index < lines.length) {
        const line = lines[index].trim()
        if (line === '') {
          index += 1
          continue
        }
        if (/^```/.test(line)) {
          const body = []
          index += 1
          while (index < lines.length && !/^```/.test(lines[index].trim())) {
            body.push(lines[index])
            index += 1
          }
          index += 1
          blocks.push(h('pre', { key: 'p' + keys.n++, className: 'dsf-md-pre' }, h('code', null, body.join('\n'))))
          continue
        }
        const heading = /^(#{1,6})\s+(.+)$/.exec(line)
        if (heading !== null) {
          blocks.push(h('div', {
            key: 'h' + keys.n++,
            className: 'dsf-md-h dsf-md-h' + heading[1].length,
          }, renderInline(heading[2])))
          index += 1
          continue
        }
        if (/^(---+|\*\*\*+|___+)$/.test(line)) {
          blocks.push(h('hr', { key: 'r' + keys.n++, className: 'dsf-md-hr' }))
          index += 1
          continue
        }
        if (line.charAt(0) === '|' && index + 1 < lines.length && /^\|[\s:|-]+\|$/.test(lines[index + 1].trim())) {
          const rows = []
          while (index < lines.length && lines[index].trim().charAt(0) === '|') {
            rows.push(lines[index].trim())
            index += 1
          }
          const cellsOf = row => row.replace(/^\|/, '').replace(/\|$/, '').split('|').map(cell => cell.trim())
          const head = cellsOf(rows[0])
          const rest = rows.slice(2).map(cellsOf)
          blocks.push(h('table', { key: 't' + keys.n++, className: 'dsf-md-table' },
            h('thead', null, h('tr', null, head.map((cell, cellIndex) => h('th', { key: cellIndex }, renderInline(cell))))),
            h('tbody', null, rest.map((row, rowIndex) => h('tr', { key: rowIndex },
              row.map((cell, cellIndex) => h('td', { key: cellIndex }, renderInline(cell)))))),
          ))
          continue
        }
        if (line.charAt(0) === '>') {
          const body = []
          while (index < lines.length && lines[index].trim().charAt(0) === '>') {
            body.push(lines[index].trim().replace(/^>\s?/, ''))
            index += 1
          }
          blocks.push(h('blockquote', { key: 'q' + keys.n++, className: 'dsf-md-quote' }, parseMarkdown(body, keys)))
          continue
        }
        if (/^([-*+]|\d+[.)])\s+/.test(line)) {
          const items = []
          while (index < lines.length) {
            const item = /^(\s*)([-*+]|\d+[.)])\s+(.*)$/.exec(lines[index])
            if (item === null) break
            items.push({ indent: item[1].length, ordered: /^\d/.test(item[2]), text: item[3] })
            index += 1
            // A wrapped continuation still belongs to the item above it.
            while (index < lines.length) {
              const row = lines[index]
              if (row.trim() === '' || /^(\s*)([-*+]|\d+[.)])\s+/.test(row)) break
              items[items.length - 1].text += ' ' + row.trim()
              index += 1
            }
          }
          blocks.push(renderList(items, keys))
          continue
        }
        const paragraph = []
        while (index < lines.length) {
          const row = lines[index]
          const trimmed = row.trim()
          if (trimmed === '') break
          if (/^(```|#{1,6}\s|>|\||([-*+]|\d+[.)])\s)/.test(trimmed)) break
          if (/^(---+|\*\*\*+|___+)$/.test(trimmed)) break
          paragraph.push(row)
          index += 1
        }
        if (paragraph.length === 0) {
          index += 1
          continue
        }
        blocks.push(h('p', { key: 'g' + keys.n++, className: 'dsf-md-p' }, renderLines(paragraph, keys)))
      }
      return blocks
    }

    function renderMarkdown(text) {
      const source = String(text === undefined || text === null ? '' : text).replace(/\r\n?/g, '\n')
      return parseMarkdown(source.split('\n'), { n: 0 })
    }

    function ThreadTurn({ row }) {
      const isUser = row.role === 'user'
      const rendered = useMemo(() => (isUser ? null : renderMarkdown(row.text)), [isUser, row.text])
      return h('div', { className: isUser ? 'dsf-turn dsf-turn-user' : 'dsf-turn' },
        h('span', { className: 'dsf-turn-role' }, isUser ? '↗ 追问' : '● 回答'),
        isUser
          ? h('div', { className: 'dsf-turn-text' }, row.text)
          : h('div', { className: 'dsf-md' }, rendered),
      )
    }

    function MarkCard({ mark, liveText, liveThinking, onAsk, onCancel, onDelete, onJump, onSaveNote }) {
      const cardRef = useRef(null)
      const liveRef = useRef(null)
      const [expanded, setExpanded] = useState(false)
      const [draft, setDraft] = useState('')
      const [busy, setBusy] = useState(false)
      const [error, setError] = useState('')
      const [noteDraft, setNoteDraft] = useState(mark.note || '')
      const [editing, setEditing] = useState(false)
      const running = mark.status === 'running'
      const stalled = mark.status === 'stalled'
      const liveAnswer = liveText || mark.live || ''

      // Keep the newest answer in view while tokens arrive, but only when the
      // user is already near the bottom — never yank them out of old history.
      useEffect(() => {
        if (!running || !liveAnswer) return
        const list = cardRef.current && cardRef.current.closest('.dsf-list')
        if (!list) return
        const distance = list.scrollHeight - list.scrollTop - list.clientHeight
        if (distance > 120) return
        const anchor = liveRef.current
        if (anchor && typeof anchor.scrollIntoView === 'function') {
          anchor.scrollIntoView({ block: 'end', behavior: 'instant' })
        } else {
          list.scrollTop = list.scrollHeight
        }
      }, [running, liveAnswer])

      const thread = Array.isArray(mark.thread) ? mark.thread : []
      let lastQuestion = ''
      for (let index = thread.length - 1; index >= 0; index -= 1) {
        if (thread[index].role === 'user') {
          lastQuestion = thread[index].text
          break
        }
      }
      const ms = mark.thread && mark.thread.length > 0 ? mark.thread[mark.thread.length - 1].ms : undefined

      const submit = async () => {
        const question = draft.trim()
        if (!question) return
        setBusy(true)
        setError('')
        try {
          await onAsk(mark.id, question)
          setDraft('')
          setExpanded(true)
        } catch (failure) {
          setError(failure && failure.message ? failure.message : String(failure))
        } finally {
          setBusy(false)
        }
      }

      const retry = async () => {
        if (!lastQuestion) return
        setBusy(true)
        setError('')
        try {
          await onAsk(mark.id, lastQuestion)
          setExpanded(true)
        } catch (failure) {
          setError(failure && failure.message ? failure.message : String(failure))
        } finally {
          setBusy(false)
        }
      }

      const stop = async () => {
        setBusy(true)
        setError('')
        try {
          await onCancel(mark.id)
        } catch (failure) {
          setError(failure && failure.message ? failure.message : String(failure))
        } finally {
          setBusy(false)
        }
      }

      return h('div', { className: 'dsf-card', ref: cardRef },
        h('div', { className: 'dsf-meta' },
          h('span', { className: mark.kind === 'question' ? 'dsf-badge dsf-badge-question' : 'dsf-badge dsf-badge-note' }, mark.kind === 'question' ? '追问' : '标记'),
          h('span', { className: statusClass(mark.status) }),
          statusLabel(mark.status) ? h('span', null, statusLabel(mark.status)) : null,
          Number.isFinite(ms) ? h('span', null, `${(ms / 1000).toFixed(1)}s`) : null,
          Number.isSafeInteger(mark.turn) ? h('span', null, `第 ${mark.turn + 1} 轮`) : null,
          shortRoute(mark.route) === null ? null : h('span', {
            className: 'dsf-route',
            title: fullRoute(mark.route) + ' — 侧栏子会话跟随主会话的模型路由',
          }, shortRoute(mark.route)),
          h('span', { style: { marginLeft: 'auto' } }, formatClock(mark.createdAt)),
        ),
        h('div', {
          className: expanded ? 'dsf-quote dsf-quote-open' : 'dsf-quote',
          role: 'button',
          tabIndex: 0,
          title: '定位到原文',
          onClick: () => onJump(mark),
          onKeyDown: event => {
            if (event.key === 'Enter' || event.key === ' ') onJump(mark)
          },
        }, mark.quote),
        editing
          ? h('div', { className: 'dsf-compose' },
              h('textarea', {
                className: 'dsf-input',
                value: noteDraft,
                onChange: event => setNoteDraft(event.target.value),
                placeholder: '给这段原文记一句自己的批注…',
              }),
              h('div', { className: 'dsf-actions' },
                h('button', { type: 'button', className: 'dsf-btn', onClick: async () => {
                  setBusy(true)
                  try {
                    await onSaveNote(mark.id, noteDraft)
                    setEditing(false)
                  } catch (failure) {
                    setError(failure && failure.message ? failure.message : String(failure))
                  } finally {
                    setBusy(false)
                  }
                } }, '保存批注'),
                h('button', { type: 'button', className: 'dsf-btn', onClick: () => setEditing(false) }, '取消'),
              ),
            )
          : (mark.note ? h('div', { className: 'dsf-note' }, mark.note) : null),
        h('div', { className: 'dsf-actions' },
          h('button', { type: 'button', className: 'dsf-btn', onClick: () => onJump(mark) }, '定位'),
          running
            ? h('button', { type: 'button', className: 'dsf-btn', disabled: busy, onClick: () => void stop() }, '停止')
            : stalled && lastQuestion
              ? h('button', { type: 'button', className: 'dsf-btn', disabled: busy, onClick: () => void retry() }, '重试')
              : null,
          thread.length > 0
            ? h('button', { type: 'button', className: 'dsf-btn', onClick: () => setExpanded(value => !value) }, expanded ? '收起' : `对话 ${thread.length}`)
            : null,
          h('button', { type: 'button', className: 'dsf-btn', onClick: () => setEditing(value => !value) }, mark.note ? '改批注' : '写批注'),
          h('button', { type: 'button', className: 'dsf-btn', onClick: () => void onDelete(mark.id) }, '删除'),
        ),
        expanded && thread.length > 0
          ? h('div', { className: 'dsf-thread' }, thread.map((row, index) => h(ThreadTurn, { key: `${mark.id}-${index}`, row })))
          : null,
        running
          ? h('div', { className: 'dsf-thread' },
              liveThinking
                ? h('details', { className: 'dsf-thinking' },
                    h('summary', null, '思考过程'),
                    h('div', { className: 'dsf-thinking-body' }, liveThinking),
                  )
                : null,
              h('div', { className: 'dsf-live-status' },
                h('span', { className: 'dsf-dot' }),
                '回答中 · 实时生成',
              ),
              liveAnswer
                ? h(ThreadTurn, { row: { role: 'assistant', text: liveAnswer } })
                : h('div', { className: 'dsf-hint' }, '子会话正在思考…'),
              h('div', { className: 'dsf-live-anchor', ref: liveRef }),
            )
          : null,
        h('div', { className: 'dsf-compose' },
          h('textarea', {
            className: 'dsf-input',
            style: { minHeight: '40px' },
            placeholder: '继续追问这段文字…（⌘/Ctrl + Enter 发送）',
            value: draft,
            onChange: event => setDraft(event.target.value),
            onKeyDown: event => {
              if (event.key === 'Enter' && (event.metaKey || event.ctrlKey)) {
                event.preventDefault()
                void submit()
              }
            },
          }),
          error ? h('div', { className: 'dsf-error' }, error) : null,
          h('div', { className: 'dsf-actions' },
            h('button', { type: 'button', className: 'dsf-btn', disabled: busy || !draft.trim(), onClick: () => void submit() }, busy || running ? '提问中…' : '提问'),
          ),
        ),
      )
    }

    // ---- the documents this session produced ----------------------------

    const DOCS_KIND = 'docs'
    const DOCS_TYPE_ID = 'dsh-sidecar-docs'
    const DOCS_TITLE = '会话文档'

    function encodeSegment(segment) {
      return encodeURIComponent(segment).replace(/%3A/gi, ':')
    }

    /**
     * Address a file the way the Host's resource model reads it. Mirrors
     * `fileAddressFor` from the workspace-path utility: a path under this
     * Session's workspace becomes workspace-relative, anything else keeps its
     * absolute spelling, and both stay in the session scope.
     */
    function fileAddressFor(sessionId, cwd, path) {
      const normalized = String(path).replace(/\\/g, '/')
      const root = typeof cwd === 'string' ? cwd.replace(/\\/g, '/').replace(/\/+$/, '') : ''
      const absolute = normalized.startsWith('/') || /^[A-Za-z]:\//.test(normalized)
      let relative = normalized
      if (absolute && root !== '') {
        if (normalized === root) relative = ''
        else if (normalized.startsWith(`${root}/`)) relative = normalized.slice(root.length + 1)
      }
      const encoded = relative.split('/').map(encodeSegment).join('/')
      return `dsh-resource://file/session/${encodeSegment(String(sessionId))}/${encoded}`
    }

    function useDocs(sessionId) {
      const [files, setFiles] = useState([])
      const [meta, setMeta] = useState({ total: 0, docCount: 0, cwd: '' })
      const [error, setError] = useState('')
      const [loading, setLoading] = useState(false)

      const load = useCallback(async force => {
        if (!sessionId) {
          setFiles([])
          setMeta({ total: 0, docCount: 0, cwd: '' })
          setError('')
          return
        }
        setLoading(true)
        setError('')
        try {
          const value = await call('docs', { sessionId, force: force === true })
          setFiles(Array.isArray(value.files) ? value.files : [])
          setMeta({ total: value.total || 0, docCount: value.docCount || 0, cwd: value.cwd || '' })
        } catch (problem) {
          setError(String(problem && problem.message ? problem.message : problem))
        } finally {
          setLoading(false)
        }
      }, [sessionId])

      useEffect(() => { void load(false) }, [load])

      return { files, meta, error, loading, reload: () => load(true) }
    }

    function DocsBody(props) {
      const sessionId = props.sessionId || lastSessionId
      const { files, meta, error, loading, reload } = useDocs(sessionId)
      const [filter, setFilter] = useState('doc')
      const [query, setQuery] = useState('')
      const [toast, setToast] = useState('')
      const [scanning, setScanning] = useState(false)

      const flash = useCallback(message => {
        setToast(message)
        window.setTimeout(() => setToast(''), 2400)
      }, [])

      const visible = useMemo(() => {
        const needle = query.trim().toLowerCase()
        return files.filter(file => {
          if (filter !== 'all' && file.kind !== filter) return false
          if (needle === '') return true
          return String(file.rel).toLowerCase().includes(needle)
        })
      }, [files, filter, query])

      const open = useCallback(file => {
        const sidebar = props.client ? props.client.sidebarRight : null
        if (!sidebar) {
          flash('侧栏不可用')
          return
        }
        try {
          sidebar.openResource(fileAddressFor(sessionId, meta.cwd, file.path))
        } catch (problem) {
          flash(`打不开：${problem && problem.message ? problem.message : problem}`)
        }
      }, [props.client, sessionId, meta.cwd, flash])

      /**
       * The transcript is virtualised and pages history in from the top, so a turn
       * that is not mounted has no row to scroll to. Page coarsely first — top for
       * an earlier turn, bottom for a later one — then step a screen at a time once
       * the turn falls between the rows that are mounted.
       */
      const jumpToTurn = useCallback(async turn => {
        const root = document.querySelector(SCROLL_ROOT)
        if (root === null) {
          flash('\u5bf9\u8bdd\u8fd8\u6ca1\u6e32\u67d3\uff0c\u5148\u6253\u5f00\u8fd9\u4e2a\u4f1a\u8bdd\u7684\u4e3b\u5bf9\u8bdd')
          return
        }
        const selector = `[data-chat-turn="${turn}"]:not([hidden]):not([hidden] *)` +
          `,[data-turn-tail="${turn}"]:not([hidden])`
        const find = () => document.querySelector(selector)
        const land = () => {
          find().scrollIntoView({ behavior: 'smooth', block: 'center' })
          flash(`\u5df2\u5b9a\u4f4d\u5230\u7b2c ${turn} \u8f6e`)
        }
        if (find() !== null) {
          land()
          return
        }
        const settle = () => new Promise(resolve => {
          requestAnimationFrame(() => requestAnimationFrame(() => {
            window.setTimeout(resolve, 40)
          }))
        })
        const mounted = () => {
          const seen = []
          for (const node of document.querySelectorAll('[data-chat-turn]')) {
            const value = Number(node.getAttribute('data-chat-turn'))
            if (Number.isFinite(value)) seen.push(value)
          }
          return seen
        }
        let stuck = 0
        for (let attempt = 0; attempt < 50; attempt += 1) {
          const seen = mounted()
          const before = root.scrollTop
          const step = Math.max(240, Math.round(root.clientHeight * 0.7))
          let next = before
          if (seen.length === 0) next = before
          else if (turn < Math.min(...seen)) next = 0
          else if (turn > Math.max(...seen)) next = root.scrollHeight
          else next = before + (turn > (Math.min(...seen) + Math.max(...seen)) / 2 ? step : -step)
          root.scrollTo({ top: next, behavior: 'instant' })
          await settle()
          if (find() !== null) {
            land()
            return
          }
          stuck = root.scrollTop === before ? stuck + 1 : 0
          if (stuck >= 3) break
        }
        flash(`\u7b2c ${turn} \u8f6e\u4e0d\u5728\u5f53\u524d\u52a0\u8f7d\u8303\u56f4\u91cc`)
      }, [flash])

      const refresh = async () => {
        setScanning(true)
        try {
          await reload()
        } finally {
          setScanning(false)
        }
      }

      const emptyHint = filter === 'doc' && files.length > 0
        ? '这个会话没有文档类产出，切到「全部」看看'
        : '这个会话还没写过文件。追问与标记里记录的问题不受影响。'

      return h('div', {
        className: 'dsf-docs',
        'data-dsh-sidecar': 'docs',
      },
        h('div', { className: 'dsf-docs-head' },
          h('div', { className: 'dsf-docs-count' },
            meta.total === 0
              ? '没有产出'
              : `${meta.total} 个文件 · 文档 ${meta.docCount}`,
          ),
          h('button', {
            type: 'button',
            className: 'dsf-btn dsf-btn-ghost',
            disabled: scanning || loading,
            title: '重新扫描本会话日志',
            onClick: () => void refresh(),
          }, scanning ? '扫描中…' : '刷新'),
        ),
        h('div', { className: 'dsf-docs-tools' },
          h('input', {
            className: 'dsf-input',
            placeholder: '按路径筛选…',
            value: query,
            onChange: event => setQuery(event.target.value),
          }),
          h('div', { className: 'dsf-seg' },
            h('button', { type: 'button', className: `dsf-segbtn${filter === 'doc' ? ' is-on' : ''}`, onClick: () => setFilter('doc') }, '文档'),
            h('button', { type: 'button', className: `dsf-segbtn${filter === 'all' ? ' is-on' : ''}`, onClick: () => setFilter('all') }, '全部'),
            h('button', { type: 'button', className: `dsf-segbtn${filter === 'code' ? ' is-on' : ''}`, onClick: () => setFilter('code') }, '代码'),
          ),
        ),
        error ? h('div', { className: 'dsf-error' }, error) : null,
        h('div', { className: 'dsf-docs-list' },
          visible.length === 0
            ? h('div', { className: 'dsf-empty' }, loading ? '读取中…' : emptyHint)
            : visible.map(file => h('div', {
                key: file.path,
                role: 'button',
                tabIndex: 0,
                className: `dsf-doc${file.exists === false ? ' is-missing' : ''}`,
                title: file.path,
                onClick: () => open(file),
                onKeyDown: event => {
                  if (event.key !== 'Enter' && event.key !== ' ') return
                  event.preventDefault()
                  open(file)
                },
              },
                h('span', { className: 'dsf-doc-main' },
                  h('span', { className: 'dsf-doc-name' }, file.name),
                  file.dir ? h('span', { className: 'dsf-doc-dir' }, file.dir) : null,
                ),
                h('span', { className: 'dsf-doc-meta' },
                  h('button', {
                    type: 'button',
                    className: 'dsf-turnbtn',
                    title: `跳到第 ${file.firstTurn} 轮`,
                    onClick: event => {
                      event.stopPropagation()
                      void jumpToTurn(file.firstTurn)
                    },
                  }, file.firstTurn === file.lastTurn ? `第 ${file.firstTurn} 轮` : `第 ${file.firstTurn}–${file.lastTurn} 轮`),
                  file.writes > 1 ? h('span', null, `写 ${file.writes} 次`) : null,
                  file.exists === false ? h('span', { className: 'dsf-doc-gone' }, '已删除') : null,
                ),
              )),
        ),
        toast ? h('div', { className: 'dsf-toast' }, toast) : null,
      )
    }

    function RailBody(props) {
      const sessionId = props.sessionId || lastSessionId
      const { marks, error, refresh, liveText, liveThinking } = useMarks(sessionId)
      const [toast, setToast] = useState('')
      usePainter(sessionId)

      const flash = useCallback(message => {
        setToast(message)
        window.setTimeout(() => setToast(''), 2600)
      }, [])

      const jump = useCallback(async mark => {
        const root = document.querySelector(SCROLL_ROOT)
        if (root === null) {
          flash('对话还没渲染，先打开一个会话')
          return
        }
        const buffer = textBuffer(root)
        const found = locate(mark, buffer)
        if (found === null) {
          flash('原文不在当前渲染窗口里：先向上滚动加载历史，再点一次')
          return
        }
        const verdict = await verify(mark, found.range)
        found.range.startContainer.parentElement?.scrollIntoView({ behavior: 'smooth', block: 'center' })
        flashActive(found.range)
        if (verdict === 'drifted') flash('已定位，但原文已被改动（哈希不一致）')
        else if (found.exact !== true) flash('已定位到最接近的位置，原文可能不完整')
        else flash('已定位到原文')
      }, [flash])

      const ask = useCallback(async (id, question) => {
        await call('ask', { sessionId, id, question })
        cache.delete(sessionId)
        notify()
        await refresh()
      }, [sessionId, refresh])

      const cancel = useCallback(async id => {
        await call('cancel', { sessionId, id })
        cache.delete(sessionId)
        notify()
        await refresh()
      }, [sessionId, refresh])

      const remove = useCallback(async id => {
        await call('delete', { sessionId, id })
        cache.delete(sessionId)
        notify()
        await refresh()
      }, [sessionId, refresh])

      const saveNote = useCallback(async (id, note) => {
        await call('update', { sessionId, id, note })
        cache.delete(sessionId)
        notify()
        await refresh()
      }, [sessionId, refresh])

      const count = marks.length
      const asked = marks.filter(mark => mark.kind === 'question').length

      return h('div', { className: 'dsf-root' },
        h(StyleTag),
        h('div', { className: 'dsf-head' },
          h('span', { className: 'dsf-head-title' }, RAIL_TITLE),
          h('span', { className: 'dsf-count' }, count === 0 ? '' : `${count} 条 · 追问 ${asked}`),
          h('button', { type: 'button', className: 'dsf-btn', onClick: () => void refresh() }, '刷新'),
        ),
        h('div', { className: 'dsf-list' },
          error ? h('div', { className: 'dsf-error' }, error) : null,
          count === 0
            ? h('div', { className: 'dsf-empty' },
                '还没有标记。在对话里选中一段文字，点浮出的「标记」或「追问」。',
                h('br'),
                '追问会在一个独立子会话里回答，主对话不受影响。',
              )
            : marks.slice().reverse().map(mark => h(MarkCard, {
                key: mark.id,
                mark,
                liveText: liveText[mark.id],
                liveThinking: liveThinking[mark.id] || '',
                onAsk: ask,
                onCancel: cancel,
                onDelete: remove,
                onJump: jump,
                onSaveNote: saveNote,
              })),
        ),
        h('div', { className: 'dsf-hint', style: { padding: '0 10px 8px' } },
          '标记过的原文在对话里会一直有浅蓝底色；点「定位」会短暂加深。',
        ),
        toast ? h('div', { className: 'dsf-toast' }, toast) : null,
      )
    }

    function HeaderAction(props) {
      usePainter(props.sessionId || lastSessionId)
      return h('span', { className: 'dsf-hbtns' },
        h(StyleTag),
        h('button', {
          type: 'button',
          className: 'dsf-hbtn',
          title: '打开追问与标记',
          onClick: () => props.openRail(),
        }, h('span', { 'aria-hidden': true }, '❖'), h('span', null, '追问')),
        h('button', {
          type: 'button',
          className: 'dsf-hbtn',
          title: '打开本会话产出的文档',
          onClick: () => props.openDocs(),
        }, h('span', { 'aria-hidden': true }, '▤'), h('span', null, '文档')),
      )
    }

    return {
      name: 'sidecar-ui',
      inject: ['slots', 'uiConversation', 'sidebarRight', 'sidebarRightTabs'],
      apply(ctx) {

        // One text gesture is offered to every consumer in registration order
        // and the first handler that calls open() wins. The registry has no
        // priority field, and registration order follows client module load
        // order — which differs between a full app launch and a client-only
        // reload. Competing on that order is exactly why the stock "quote text"
        // menu sometimes won. Owning the dispatch settles it: our handler is
        // consulted first whatever the registration order happens to be, and the
        // untouched registry still runs every other consumer afterwards.
        const gesture = {
          id: KIND,
          onInteraction(request) {
            if (request.trigger !== 'selection') return
            let text = null
            try {
              text = request.readText()
            } catch {
              text = null
            }
            if (text === null || text.trim().length === 0) {
              // readText is a snapshot: when the gesture fires after the browser
              // already collapsed the range it comes back empty, so read it live.
              try {
                const live = window.getSelection()
                text = live === null ? null : live.toString()
              } catch {
                text = null
              }
            }
            if (text === null || text.trim().length === 0) return
            request.open()
          },
        }

        const interactions = ctx.uiConversation.interactions

        ctx.effect(() => {
          const release = interactions.register(gesture)
          const original = interactions.dispatch
          const claimed = function dispatch(sessionId, request) {
            const state = { opened: false }
            let dispatching = true
            try {
              gesture.onInteraction({
                ...request,
                sessionId,
                open: () => {
                  if (dispatching) state.opened = true
                },
                preventDefault: () => {
                  if (dispatching) request.preventDefault()
                },
              })
            } finally {
              dispatching = false
            }
            if (state.opened) return gesture.id
            return original.call(interactions, sessionId, request)
          }
          interactions.dispatch = claimed
          try {
            window.__sidecarGesture = {
              installed: true,
              order: () => interactions.entries().map(entry => entry.id),
            }
            console.info('[sidecar] selection gesture is claimed ahead of the stock menu')
          } catch {
            // A window without a debug handle still works; the claim stands.
          }
          return () => {
            if (interactions.dispatch === claimed) interactions.dispatch = original
            try {
              delete window.__sidecarGesture
            } catch {
              // Nothing to clean up.
            }
            release()
          }
        }, 'sidecar: selection gesture')

        ctx.effect(() => {
          const disposers = []

          disposers.push(ctx.sidebarRightTabs.register({
            id: TYPE_ID,
            kind: KIND,
            keepMounted: true,
            title: () => RAIL_TITLE,
          }))

          disposers.push(ctx.slots.inject('conversation.chat.text-interaction', () => ctx.slots.register({
            name: 'conversation.chat.text-interaction',
            key: KIND,
            inject: () => ({ client: ctx }),
          }, SelectionBar)))

          disposers.push(ctx.sidebarRightTabs.register({
            id: DOCS_TYPE_ID,
            kind: DOCS_KIND,
            keepMounted: true,
            title: () => DOCS_TITLE,
          }))

          disposers.push(ctx.slots.inject('sidebar.right.pane.tab', () => ctx.slots.register({
            name: 'sidebar.right.pane.tab',
            key: TYPE_ID,
          }, RailBody)))

          disposers.push(ctx.slots.inject('sidebar.right.pane.tab', () => ctx.slots.register({
            name: 'sidebar.right.pane.tab',
            key: DOCS_TYPE_ID,
            inject: () => ({ client: ctx }),
          }, DocsBody)))

          disposers.push(ctx.slots.inject('conversation.session.header.utilities', () => ctx.slots.register({
            name: 'conversation.session.header.utilities',
            id: 'dsh-sidecar-open',
            order: -6,
            inject: sessionId => ({
              sessionId,
              openRail: () => openRail(ctx, sessionId),
              openDocs: () => openDocs(ctx, sessionId),
            }),
          }, HeaderAction)))

          return () => {
            for (const dispose of disposers.reverse()) {
              try {
                dispose()
              } catch (error) {
                console.error('sidecar: dispose failed', error)
              }
            }
            for (const sessionId of Array.from(painters.keys())) {
              const owner = painters.get(sessionId)
              painters.delete(sessionId)
              if (owner && typeof owner.cleanup === 'function') owner.cleanup()
            }
            dropHighlightStyle()
          }
        }, 'sidecar: seats')
      },
    }
  },
})
