# Trinitydeepseek1017

A multi-node router for OpenCode Go, built so that every request leaves from the
machine that owns the key it uses.

## The idea

Each machine (a *node*) holds exactly one OpenCode Go key and has its own public
egress IP. A request starts on the node where OpenCode runs and is served by that
node's key. Only when that key reaches its limit does the request travel to
another node, which then sends it upstream with its own key and its own IP.

No key ever leaves the machine that owns it.

```
node-1 (local PC)  ──▶ opencode.ai          local key, local IP
node-2 (cloud hub) ──▶ opencode.ai          cloud key, cloud IP
node-3 (other)     ──▶ opencode.ai          its key, its IP
```

## Rules

| Moment | Action |
|---|---|
| New session | start on the local node |
| Session in progress, home node has headroom | stay put |
| Home node below threshold | force a move |
| Context collapses (compaction) | move home to local, if it has room |
| Every node below threshold | fail with a detailed error |

A session sticks to the node whose prompt cache is warm. Moving it mid-session
rebuilds that cache, which costs far more than the request itself.

## Status

Milestone 0: the probe. `cmd/probe` is a pass-through that records the exact
request headers and the tail of the streamed response, so we can confirm where
`opencode.allowance` appears before building the router around it.

## Layout

```
cmd/probe/     M0 traffic probe (pass-through, logs headers and stream tail)
internal/      router packages (added from M1 on)
```
