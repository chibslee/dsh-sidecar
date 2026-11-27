![A selected passage with its Mark and Ask bar, and the right sidebar listing this session's marks and produced documents](preview.svg)

A session's right sidebar carries two things, neither of which touches the main context.

## Ask and mark

DSH hands one selection gesture to every registered consumer in turn and stops at the first that calls `open()`, while registration order follows client module load order — which differs between an app launch and a page reload, so the stock Quote menu sometimes won the race. This plugin owns that dispatch: it is consulted first whatever its registration position, and only falls through to the other consumers (including the stock Quote) when it does not take the gesture. `window.__sidecarGesture.order()` prints the current registration order.

Select any passage of the conversation and a small bar appears. **Mark** stores the passage in the sidebar and lets you attach a note; **Ask** answers in a separate side session and writes the answer only into the sidebar — the main session log gains no event and its context is untouched. Marked passages keep a light blue tint in the conversation, and **Locate** jumps back to them.

**The child is not blind.** A side session cannot see the main one, so *"which version is this version?"* used to be unanswerable. Every ask first locates which turn the selected passage came from: the quote is cut into 12-character shards and fuzzy-matched against every message of the main conversation (markdown markers are flattened first, since the UI hands us rendered text); a 50%+ coverage wins the turn. The prompt then carries **that turn, one turn either side, and the last two turns** as plain text (2600 chars per turn, 14000 total, 20 s cache), falling back to the newest six turns when nothing matches. Only messages you typed yourself are included; system reminders, skill injections, and runtime snapshots are filtered out. Measured on a 194-turn session: a 59-character quote hit its origin turn at 87% coverage, with the runner-up at 7%.

## Session documents

A task writes handoffs, reports and scripts across many turns, and until now finding them again meant scrolling back. This tab reads the session's own log and lists those files:

- name, directory, which turns it was written in, how many times, whether it still exists
- filter by document / code, or search by path
- click a row and the file opens in the sidebar preview

The index only knows what the tools reported: `write`, `edit`, `str_replace_editor`, including the sub-calls bridged out of `run_code`, plus whatever was delivered through `present`. **Files written through shell redirection (`cat > f`, `tee`) are not listed** — those live in the change cards or in git. Reading the log is read-only: it writes nothing to the session and leaves its context untouched. The index is cached for 20 seconds; press **Refresh** to scan again.
