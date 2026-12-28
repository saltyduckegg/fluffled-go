# Fluffle

A router for OpenAI-compatible inference endpoints that lets several accounts on
several machines share traffic without any key leaving the machine that owns it.
Each request is served by a node using its own credential, so an account never
sees another account's egress address.

Fluffle is the project name; new builds are `fluffled`. The already-deployed
service names and a few legacy wire identifiers are unchanged for now, because
renaming them would force a coordinated redeploy (see
[Compatibility](#compatibility)).

```
laptop ──TLS──▶ hub A ──▶ upstream
   └────TLS──▶ hub B ──▶ upstream
node-c ──TLS──▶ hub A
   └────TLS──▶ hub B
hub A ◀──── hub link (TLS pin + per-pair token) ────▶ hub B
```

Two hubs may peer. Every node connects to both when it can. A new session draws
a reachable, non-draining hub as its **owner**, weighted by deadline pressure
(the highest-pace hub gets double weight). The owner draws the serving account
from its pool (itself, every node connected to it, and the peer hub's own key),
weighted by pace with the highest-pace account doubled; the entry node is in
that pool. When the draw picks the entry node, the hub tells it to serve locally
with its own key instead of relaying the request back. If no hub is reachable,
the node serves locally.

## How it behaves

| Moment | What happens |
|---|---|
| New session | draws a non-draining hub as owner by pace (highest pace ×2); the owner draws its pool by pace (highest pace ×2), including the entry node, and the entry node serves locally when drawn |
| Same session later | sticks to its owner hub; only a plan-spent `429` moves it, and a hub-owned session also fails over when its owner hub is unreachable; within a process's provider chain it sticks to its selected provider while usable |
| Context collapses (>50%) | that conversation compacted; the session stays on its account; the provider chain treats it as a cold point and re-evaluates provider priority |
| A plan is spent (`429`) | the session may move to another account, or once to the other hub; with multiple providers the edge first cools the provider, retries the same buffered request on the next usable provider, and sticks the session there |
| Burst rate limit (`rate_limit_error`) | with a multiple-provider chain it is handled like any upstream `429` (cooling, then fallback); with no usable next/last provider the upstream `429` is passed through after the cooldown is recorded |
| Rate or allowance switch (OpenCode ↔ another provider) | the conversation is forwarded as it stands (a cached summary is reused, a never-summarized conversation stays raw) with no new summary and no `503`; later turns on the new account stay raw while it is usable. Every allowance signal counts: burst and plan-spent `429`, OpenDesign's five-hour block, and a weekly-full window |
| Owner hub down/unhealthy | the node promotes the other hub, advances the epoch, and keeps the `Home`/`Served-By` hint; the old hub never reclaims |
| A session moves for any other reason | the receiving account gets a summary when one can be made; if every provider and the fallback fail, the request is refused with `503` and the original prefix is never forwarded |

Deadline pressure is `pace = (target − monthly used) / days until reset`. A node
that must spend to reach `target` before its reset attracts traffic; one that is
already there does not. The hub applies the same score to itself and to every
node connected to it, so a request arriving from a node is placed globally, not
just locally.

A node compares itself with every account the owner hub can place on: the hub
answers `GET /status?pool=1` with its own status, every connected node's and the
peer hub's. A relayed request also comes back marked with the node or hub that
really served it, so the entry node logs the full session and the hop chain, e.g.
`router: session=ses_db48... laptop -> hub-a -> node-c answered 200`, rather than
naming the gateway that only forwarded it. The owner hub logs each placement
candidate and the selected node with its `month`, `reset`, `pace` and `headroom`,
so a session's target and the reason for it can be read next to that answer. The
owner hub also reports its placement result over the same response, when the
entry node asks for it, so the entry's own log carries the same picture:

```text
router: place session=ses_db48... owner=hub-a candidates=[hub-a month=3% reset=2027-01-01 pace=0.0346 headroom=0.97 usable=true; laptop reason=source; status unavailable; node-c month=73% reset=2026-12-12 pace=0.0321 headroom=0.27 usable=true] selected=node-c month=73% reset=2026-12-12 pace=0.0321 headroom=0.27 usable=true reason=weighted pace 0.0321 weight=0.0642 share=72%; skipped source laptop
```

A move adds the serving-node pair and both paces before the candidates, e.g.
`router: place session=ses_db48... owner=hub-a move node-c -> node-b old_pace=0.0321 new_pace=0.0297 reason=serving account moved; candidates=[...] selected=node-b ...`.
Every forwarded request asks for the result, so a sticky turn is reported too
when the hub actually moves it; only a sticky turn the hub keeps and an older
hub that does not report its result add no such line. An older hub returns its
usual status for the pool query, and the node falls back to comparing the
gateway alone.

When the owner hub is unreachable, unhealthy or draining, the node fails over to
the other hub and raises the owner epoch. If the session was served by a still
reachable node key, the new owner continues on that same account without
compaction (`Served-By`); if it was served by the dead hub's own key or there is
no hint, the new owner summarizes first. A request that cannot be summarized is
refused with `503`. A moved body that is only the verbatim tail a move forwards
anyway, such as the short prompt a client-side compaction hands over, carries no
earlier prefix to hide: it is forwarded as it is instead of being refused, which
would strand the conversation. The old hub does not reclaim an existing session
when it comes back; new sessions may pick it again.

A rate or allowance switch is different from that move rule. When the old account
is unusable because of a rate or allowance signal — a burst or plan-spent `429`,
OpenDesign's five-hour block, or a weekly-full window — and the switch crosses
OpenCode and another provider, the request is forwarded as it stands: a cached
summary is reused, a never-summarized conversation stays raw, and no summariser
runs. The same rule covers the node's same-request retry, a blocked local provider
on the next turn, the hub's next-turn re-placement and its in-request fallback
after a peer `429`. The internal `X-Fluffle-Direct-Switch` marker travels with
`X-Fluffle-Moved`, so an older hub that ignores the new marker summarizes exactly
as before; both are stripped before an upstream or a client sees them.

The summary that stands in for a moved conversation is cached per conversation
(up to a few prefixes each, LRU bounded by `compact.cache_size`), so later turns
reuse it instead of calling the summariser again. A subagent has its own
conversation id even though it shares its parent's affinity id, so its short
prompt neither replaces the parent's summary nor looks like a compaction. Move
state is per conversation: a moved parent stays summarized, while a new subagent
conversation is a first placement. That first placement holds only while the
affinity's main record is live in this process; after a node restart or a
session-table eviction the persisted set still knows the affinity, so a brand-new
child is treated as moved (summarized, or refused with `503`) rather than
first-placed raw. Placement is per conversation too: a subagent has its own owner
and epoch, can run on a different node or hub from its parent, and does not follow
the parent when it moves. A served subagent stays on its
account; if that account is gone and the conversation cannot be summarized, it
is refused instead of being sent raw to a new account, and the parent can start a
new subagent. A legacy client without a conversation id falls back to the session
id, so its move and placement state are session-level.

The summariser is an ordered provider chain (`compact.providers` in the hub's
configuration). A hub ships MiniMax `DeepSeek-Flash` (base
`https://api.minimaxi.com/v1`, behind its five-hour quota probe), then
OpenDesign `deepseek-v4.1-flash-1214` (base
`https://amr-link.open-design.ai/v1`, `quota_floor: 0`, on hubs that hold its
key), then the hub's own OpenCode Go account with model
`deepseek-v4.1-flash`. Providers are tried in order with their own quota floor
and input limit, and the first success ends the chain. If every provider fails,
the hub falls back to its own OpenCode Go key and `deepseek-v4.1-flash`; that
sends the summarized conversation text to the hub's Go account, which the startup
and request logs warn about and `/status.compact` reports. Set
`compact.go_fallback.enabled` to `false` to disable it. The fallback is bound to
the configured `opencode-go` provider (its base, path, auth and key), never to
whichever provider happens to be first; an explicit legacy
`go_fallback.model: "hy4-flash"` is still honoured. A moved request whose chain
and fallback both fail is refused with `503`; the original prefix is never
forwarded. The raw-switch rule above is the exception. The previous
single-provider `compact` block is still accepted.

**Known limitation.** The node persists the affinity ids it has already placed
in `session_state_file` (`session-state.jsonl` by default, a bounded FIFO of
16 384 salted hashes), so a node restart or the 8192-session table eviction no
longer makes a known affinity look new: its next conversation is summarized, or
refused with `503` when it cannot be summarized, and never first-placed raw on
another hub or key. A brand-new affinity is still a normal first placement. The
remaining limits are: the hub's own affinity, moved and summary-cache state is
still in memory, so a hub restart re-opens the window for sessions it was
serving; a corrupt, unreadable or oversized state file runs that process
degraded (every affinity not yet placed is treated as moved), and the affinities
a damaged file lost stay lost; a state file with a malformed data line keeps its
valid entries and is compacted, but also runs degraded because the lost line may
have held a known affinity; a marker that cannot be written also degrades the
run, since a later lost state file could then look like a first enable; a runtime
state-file write failure (a failed append or rewrite) records an empty
`<path>.dirty` marker beside the file, so the next start runs degraded and every
not-yet-placed affinity is moved until a successful full rewrite clears it, even
if the file on disk is valid but stale; an unusable state path (a missing parent
directory, a permission or stat error, a directory at the path) disables
persistence and also runs that process degraded, so nothing is first-placed raw;
a missing or empty file is a fresh set that is not degraded only on first
enable, which writes an empty `<path>.enabled` marker beside it — a state file
lost or emptied after that (marker present) degrades the run the same way, so
every affinity not yet placed is moved (summarized, or refused with `503`),
never raw; a changed `session_salt` invalidates the file (degraded, as after
rotation); and the set holds only the newest 16 384 affinities, so an affinity
older than that is no longer known. A new conversation under an already-placed
affinity is summarized once after a restart. A subagent's owner and epoch are in
memory too: while the affinity's main record is live in this process a new
subagent conversation is a first placement, but after a restart or a
session-table eviction the node forgets which hub served a child and the child
is treated as moved (summarized, or refused with `503`) rather than first-placed
raw.

A node rejoins each configured hub on its own after a drop, with a backoff, and
serves locally with its own key while no hub is reachable.

## Multiple providers and priority routing

A process (node or hub) can configure more than one upstream provider. The
ordered `providers` array is the priority list: index 0 is preferred and later
entries are fallbacks. Each entry has its own local credential, base URL, path
prefix, auth header/scheme, extra headers, session header, request encoding,
usage endpoint/key, and optional model and cooldown:

```json
{
  "providers": [
    {
      "name": "open-design",
      "base_url": "https://amr-link.open-design.ai",
      "path_prefix": "",
      "session_header": "X-Opencode-Session",
      "request_encoding": "auto",
      "usage_url": "",
      "usage_key": "",
      "auth_header": "Authorization",
      "auth_scheme": "Bearer",
      "key_file": "open-design.key",
      "model": "deepseek-v4.1-flash-eco",
      "cooldown_seconds": 60
    },
    {
      "name": "opencode-go",
      "base_url": "https://opencode.ai",
      "path_prefix": "/inference/go/openai",
      "session_header": "X-Opencode-Session",
      "request_encoding": "auto",
      "usage_url": "/inference/go/v1/usage",
      "usage_key": "opencode",
      "auth_header": "Authorization",
      "auth_scheme": "Bearer",
      "key_file": "opencode-go.key",
      "cooldown_seconds": 60
    }
  ]
}
```

A client may send one of three model ids to select how a request is placed.
`deepseek-v4.1-flash` is the default and keeps today's routing (configured
provider order on a node, the Beijing time share on a hub);
`deepseek-v4.1-flash-opendesign` always prefers a usable OpenDesign account and
`deepseek-v4.1-flash-opencode` always prefers a usable OpenCode Go account, both
independent of the time of day, with a pace-weighted fallback to the remaining
usable accounts. Placement reason, logs and `/status.placement` record the
selected `rule` and `branch`, and outbound requests always carry the base
`deepseek-v4.1-flash` unless the provider entry sets its own `model`.

`config.multi-provider.example.json` is the complete node example (OpenDesign /
Open Design Go first, OpenCode Go fallback); `config.example.json` remains the legacy
single-provider form. `config.hub.example.json` shows the hub chain, where MiniMax
is first: MiniMax `DeepSeek-Flash` (its own `minimax.txt`) → OpenDesign
`deepseek-v4.1-flash-eco` (on hubs that hold `open-design.key`) → OpenCode Go.
MiniMax is deployed on the hubs only; the laptop and node-c keep their
OpenDesign → OpenCode Go chain and never receive the MiniMax key. The legacy
`provider` block plus top-level `key_file` is still valid and behaves as a
one-provider chain. Setting `provider` (or the top-level `key_file`) together
with `providers` is rejected at startup as
ambiguous. `providers[]` entries must each have a unique `name`, `base_url`,
`session_header`, auth/usage fields as needed, and an existing local
`key_file`. `providers` is accepted for both `node` and `hub` roles; hub
compaction's `go_fallback` uses the configured `opencode-go` provider's route
settings and key, not the first provider's.
Hub placement treats each configured provider deployment as its own placement
account, as described below.

Every provider keeps its own credential in its own local `key_file` (plain or
sealed, read through the same secret reader). A key never leaves the machine
that owns it and never appears in logs, `/status`, hub handshakes or another
provider's requests; each provider's usage poll also uses only that provider's
own `usage_url`, auth header and extra headers, and one provider's usage
failure never overwrites another provider's snapshot.

**Selection and triggers.** When the edge serves a request (on a node serving
locally, after the hub drew this node, on a hub's own local traffic, or on a hub
peer's terminal egress), it picks among this process's own configured providers:

- A new session/conversation, or a cold point, picks the first usable provider in
  priority order; lower-priority providers are not contacted while a higher one
  is usable. A request whose top-level `model` is `deepseek-v4.1-flash-opendesign`
  or `deepseek-v4.1-flash-opencode` instead prefers the configured `open-design`
  or `opencode-go` provider on a cold/new selection, falling back to the
  configured order when that provider is unusable. The base
  `deepseek-v4.1-flash`, a missing model and any other model keep the configured
  order.
- A provider is skipped when it is **weekly full** — a fresh usage snapshot with
  `weekly.percent >= 100`, or a weekly window marked exhausted/depleted or with
  zero remaining allowance — or when it is **cooling** after an upstream HTTP
  `429`, or when its egress path is cooling down. A missing weekly field, a
  stale snapshot, or an empty `usage_url` does not by itself trigger weekly
  fallback, and the existing headroom/`spill_below` thresholds do not trigger
  provider fallback.
- **HTTP 429 or wallet/quota HTTP 402** from the selected provider marks that
  provider cooling with a
   deadline that honors a valid `Retry-After` (delta-seconds or HTTP-date), else
   `cooldown_seconds` (default 60s). When the request body has been buffered, the
   same request is transparently retried on the next usable provider so the
   client can still receive `200`; if the last/only provider is the one that
   answered `429` or `402`, its response is passed through after recording the
   cooldown.
  The request also falls to the next provider after a pre-connect transport
  failure when another provider is usable.
- **OpenDesign limit classification.** For `open-design`, 429/400 responses on
  real inference traffic are classified from the inference status, headers and a
  bounded prefix of the body only (no console/session API calls and no local
  7-day quota calculation).
  Short-term/concurrency limits (`rate_limit_error`, burst/concurrency wording,
  or a missing/unknown/non-JSON body) only cool the provider (valid
  `Retry-After` else `cooldown_seconds`) and fall back; they never start the
  long block, even with a long `Retry-After`. Explicit window/quota-exhaustion
  signals (`model_window_limit`, `model_limit_exceeded`, `quota_exceeded`, or
  explicit window/quota-exhausted wording) start the long block and also record
  a provider cooldown. On HTTP `400` the window error code is the signal and
  `Retry-After` is optional; a `400 + Retry-After` without a window signal stays
  a normal bad request, and ordinary 400 invalid-request fallback/pass-through
  is unchanged. The long block duration is a valid `Retry-After` header
  (delta-seconds or HTTP-date), else a body `retryAt`/`retry_at` RFC3339
  timestamp (top-level or inside `error`), else `open_design_block_seconds`
  (default five hours); a positive upstream wait is used exactly even when
  shorter than five hours, and missing/invalid/past values fall back to the
  default. A last/only provider's 400 window response passes its upstream 400
  body and headers through after recording the block and cooldown. OpenDesign
  429/400 logs include the provider, upstream status, decision branch, a
  sanitized truncated error-body excerpt, the `Retry-After` value/state, and the
  effective block/cooldown durations and deadlines; configured keys, base URLs
  and credential tokens are redacted.
- When no provider is usable before sending (all weekly full, cooling or
  unavailable), the edge returns a readable HTTP `503` naming every provider and
  its reason, and dials no upstream.

**Cooldown and recovery.** A cooling provider becomes usable again when its
cooldown deadline passes; a weekly-full provider becomes usable again when a
fresh polled usage snapshot is no longer full. New sessions and cold points then
pick it again, and status clears `cooling`/`weeklyFull` (and the logs record the
recovery reason). The provider's own usage polling schedule is independent of
every other provider.

**Session stickiness and cold-point re-homing.** A session sticks to the
provider it was served by while that provider stays usable — later turns keep
going there even after the preferred provider recovers. If the provider becomes
unusable (weekly full, 429 cooling, egress failure), the session moves to the
next usable provider in priority order and stays on that fallback provider until
either the fallback becomes unusable or a cold point arrives. Cold points are a
new session, a new conversation under the same affinity, and a context
compaction (the conversation shrinks by more than half, the same collapse
boundary the router uses elsewhere). At a cold point the provider priority is
re-evaluated and the session returns to the preferred provider if it is usable.

**Model rewrite and session headers.** When a provider entry sets `model`, the
top-level `model` field of outbound JSON request bodies sent to that provider is
replaced with it (other fields are preserved; non-JSON bodies are untouched).
When it does not, the client's model is forwarded with one normalization: a
recognized strategy id (`deepseek-v4.1-flash-opendesign` or
`deepseek-v4.1-flash-opencode`) becomes the base `deepseek-v4.1-flash`, so no
strategy suffix ever reaches an upstream; the base model and any unknown model
id pass through unchanged. The node's routing
affinity still reads the primary/first provider's `session_header` across the
cluster, while the selected provider's own `session_header` is used on the
outbound request so a fallback provider with a different header still receives
a conversation id.

**Status and logs.** `/status` keeps all existing top-level fields (`key`, `ok`,
`fresh`, `headroom`, `windows`, `spend`, `egress`, `serveLocal`, `draining`,
`id`, `role`, `binding`, etc.; the top-level snapshot reflects the first
provider with a usage endpoint, or the legacy/primary provider when only that
one has one) and adds `activeProvider`, `fallbackReason`, and a
`providers` array with each provider's `name`, `order` (1 is highest priority),
`model`, `usable`, `active`, `cooling`, `cooldownUntil`, `weeklyFull`,
`headroom`, `windows`, `ok`, `fresh`, `error`, `reason`, `lastSelectedAt`,
`selections` and, on the active fallback provider, `fallbackReason`. Logs name
the provider served/selected, every skipped or fallback reason
(`weekly_full`, `rate_limited`, `egress_failure`/`unavailable`) and recovery,
never credentials.

**Hub provider-account placement and OpenDesign.** A hub reads each node's
additive `providers[]` list from `/status` and treats every configured provider
deployment as an independent placement account (`laptop/open-design`,
`laptop/opencode-go`, hub and other node accounts). A minimal legacy
single-provider node with no explicit `provider.name` emits no `providers[]`
list and remains one node-level account with no provider hint; a legacy
provider with an explicit name exposes its named provider account. Selecting
an account sends an internal provider hint so the target node, hub edge or peer
hub serves exactly that provider instead of its local priority chain; the hint
is stripped from client and upstream requests. The `open-design` provider name
identifies OpenDesign.

When at least one OpenDesign account is usable, a new session's first
placement uses the explicit **time-share branch**: OpenDesign is drawn with
`open_design_peak_share` (default **95%**) during Beijing time `[09:00, 11:00)`
and `[14:00, 18:00)`, and with `open_design_offpeak_share` (default **50%**)
during all other hours, ignoring its pace, headroom, target and weekly-full
snapshot because its only goal is exhausting weekly quota. The remaining share
uses the original pace-weighted draw over every non-OpenDesign account,
including the laptop's `opencode-go` account. There is no separate numeric 10x
weight; the explicit time share wins, using fixed UTC+8 so the host timezone
cannot shift the windows. When no OpenDesign account is usable, placement is
100% the unchanged original non-OpenDesign pool. Local fallback after a peer
failure uses the same time-share rule.

Two further top-level model ids select a time-independent strategy for every
placement decision the request makes (first placement, re-placement/failover,
the hub's local fallback after a peer failure, and a node's local cold/new
selection). `deepseek-v4.1-flash-opendesign` prefers any usable `open-design`
account at every hour; `deepseek-v4.1-flash-opencode` prefers any usable
`opencode-go` account plus provider-less legacy node/hub accounts, which are
this deployment's OpenCode Go account. They never draw from the Beijing share:
within the OpenDesign family the existing uniform OpenDesign draw applies, and
within the OpenCode Go family the existing pace-weighted draw applies. When the
preferred family has no usable account, placement falls back to the remaining
usable accounts by the original pace weights (never to the time share). The
strategy is read from the request body's top-level `model`, so it reaches a hub
through a node or a peer hub with no extra header; a warm sticky session stays
on its current account, and a manual model switch is not a move. A request that
carries neither of these ids keeps the default behavior above.

A window/quota-exhaustion `429` or `400` from `open-design` on real inference
traffic blocks that provider account (`node/open-design`) until the effective
deadline: a valid `Retry-After` header (delta-seconds or HTTP-date), else a body
`retryAt`/`retry_at` RFC3339 timestamp, else `open_design_block_seconds`
(default 18000 / five hours). A positive upstream wait is honored exactly even
when shorter than five hours; the same buffered request still retries the next
provider transparently, and the last/only provider's 400 window response is
passed through as upstream 400 after recording the block. A short-term or
concurrency `429` on real inference traffic (for example `rate_limit_error`,
burst/concurrency wording, or an unknown/empty body) only cools the provider and
does not block it. A probe response body and its `Retry-After` are not
classified: any non-2xx probe result keeps the block and reschedules the next
probe one configured block interval later. Other
OpenDesign accounts on other nodes or the hub stay independent and usable
according to their own state. A later turn of a locally served OpenDesign
session whose local account is blocked is sent to a hub for the normal not-kept
and summarize/move-or-refuse handling instead of continuing raw on another
local provider. The block and probe state (blocked, blockedUntil, nextProbeAt,
last probe result/attempt, revision, update time) is shared between peer hubs
over the peer tunnel, reconciled on change, reconnect and periodic sync, and is
in memory only. The requesting node reports its window-exhaustion block
promptly over the tunnel with the effective deadline, so hub placement follows
the same `Retry-After`/`retryAt`-derived or default deadline; a short-term 429
sends no block event. After the block expires a hub sends a probe control
message to the OpenDesign host node (deduplicated across communicating hubs
with a shared claim); the node performs one minimal OpenAI-compatible chat
completion with OpenDesign's own base URL, path prefix, model, auth, extra
headers and key file using an ephemeral probe session that does not touch
client session stickiness. A 2xx from a probe claimed against the current block
clears the block, records recovery and resumes time-share placement; a result
from an older block generation is discarded so it cannot clear a newer block.
Any non-2xx, transport error or timeout keeps it blocked and schedules the next
probe one block interval after the failed probe completes.
`open_design_probe_timeout_seconds` bounds the probe request (default 10).

`/status` adds an `openDesign` object on hubs (shared block state per account)
and on nodes (local edge state), a `placement` object on hubs with the last
decision's `rule`, `branch`, `selected`, `providerAccount` and `providerHint`,
and additive `providers[]` fields `blocked`, `blockedUntil`, `nextProbeAt`,
`lastProbeResult`, `lastProbeError`, `lastProbeAt`, `probeAttempts` and
`recoveredAt`. Logs record the placement rule (`time-share`, `original`,
`open-design-priority` or `opencode-priority`), branch, selected account and
hint, with the Beijing share/window only for the time-share rule,
the block, probe claims/results and recovery, never credentials.

The client still points at the local Fluffle router (`http://127.0.0.1:<port>/v1`)
and uses a placeholder key; Open Design Go and OpenCode Go are simply ordered
upstream providers behind that node. No CC Switch is needed because the client
never talks to the vendor endpoints directly. Open Design Go has no documented
public usage JSON endpoint, so its window/quota-exhaustion block triggers on
explicit upstream `429`/`400` exhaustion signals (short-term 429s only cool and
fall back); provider entries that expose `usage_url` with weekly windows (such
as OpenCode Go) are also skipped before sending when the fresh snapshot reports
weekly full.

## Client identity

Upstreams must see the identity of the node that serves a request, never the
identity of the client that originated it. On every egress the edge rewrites:

```text
User-Agent: opencode/<build>/<version>/<client>
X-Opencode-Client: <client>
```

A session this node started keeps the id its client sent. A request relayed
from another node rewrites every session, affinity and parent header to a
`ses_` id derived from this node's salt and key, so the upstream sees one
consistent identity and two accounts never share a session id. Derivation is
deterministic, so ids that were equal stay equal and parent/child relations
survive.

Requests to an OpenCode host are gzipped on egress the way the real client
does: a JSON POST is compressed with no minimum size under
`provider.request_encoding: auto` (the default), and the body is compressed
once at the final upstream. `gzip` forces compression for any target and
`none` disables it. A request the client already gzipped is decoded once and
re-encoded only if the target wants gzip, so it never carries two layers.

The version comes from the first usable source:

1. `client_identity.version`, or a JSON file named by `metadata_path`
2. read-only installation metadata (OpenCode Desktop's version file, npm/Bun
   package manifests, or a sidecar next to the binary)
3. a stable GitHub release selected `lag` versions behind latest
4. `client_identity.fallback_version`

Nothing executes `opencode` or a package manager. The GitHub lookup runs in the
background and is cached for `refresh_hours`; while it is unavailable the node
uses the fixed fallback, or the configured version when one is set. Startup logs
the effective version and where it came from, and each lookup logs the chosen
version, lag or failure. The real client User-Agent has no platform segment, so
platform is kept as local metadata and is not appended to the wire value.
`client_identity.mode` is `auto` by default; `fixed` uses the configured version
and `off` is a diagnostic copy-through mode.

## Layout

```
cmd/fluffled/     the daemon; the config's role selects hub or node
cmd/keytool/      seals a credential file with a passphrase
cmd/probe/        M0 traffic probe, kept for diagnosing the upstream
cmd/sim/          routing simulation
internal/edge/    OpenAI-compatible entry, key injection, session rewrite, 429 split
internal/clientidentity/ node-local OpenCode identity and upstream header rewrite
internal/meter/   allowance parsing and the three windows
internal/usage/   /v1/usage client
internal/tunnel/  yamux link, HTTP over streams
internal/relay/   hub routing, node-side placement, affinity
internal/health/  pace, usability, legacy move policy
internal/egress/  local upstream transport health and cooldown
internal/compact/ summariser and its cache
internal/secret/  AES-GCM credential files
internal/tlsutil/ self-signed certificate and fingerprint pinning
```

## Run

See [DEPLOY.md](DEPLOY.md) for the topology and the deployed builds, and
[CLIENT.md](CLIENT.md) for pointing an OpenAI-compatible client at a node
(OpenCode is one example). The upstream is not built in: every node's
`provider` block (or ordered `providers` list) in its config names the base
URL, session header, usage endpoint and usage key.

```sh
go build -o bin/fluffled ./cmd/fluffled
./bin/fluffled -config config.json
curl http://127.0.0.1:8787/status
```

## Test

```sh
go vet ./...
go test ./...
```

## Compatibility

The rename is deliberately partial. The running deployment still uses the
pre-rename `noded` binaries, the `TrinityNode` scheduled task, the
`trinity-node` systemd unit, and the `/home/trinity` paths on node-c. Sealed key
files still start with `trinity-key-v1`, and the passphrase variable is still
`TRINITY_KEY_PASSPHRASE`.

On the wire, a relayed request is identified by the authenticated tunnel rather
than by a synthetic header. Internal headers are `X-Fluffle-Moved` (a quota
move), `X-Fluffle-Direct-Switch` (a rate-limit switch that keeps the
conversation's representation; it always travels with `X-Fluffle-Moved`),
`X-Fluffle-Owner`/`Epoch`/`Home` (the session's owner and its failover
generation), `X-Fluffle-Served-By`/`Want-Served-By` (the account that really
served it), `X-Fluffle-Placement`/`Want-Placement` (the owner hub's placement
result, sent only when the entry node asks for it), `X-Fluffle-Serve-Local` (the
hub asks the entry node to serve this request itself), and `X-Fluffle-Hop`/`From`
on a hub-peer egress. They are
stripped before anything reaches an upstream or a client, and a client cannot
forge one to steer routing. The old `X-Trinity-*` names are still read and
written while older nodes are connected. Remove the legacy names once every
node runs this build.

`GET /status` advertises `serveLocal` on a node that understands the hand-back.
A hub only sends `X-Fluffle-Serve-Local` to a source that advertises it; when an
older source is drawn, it is left out of the re-draw, so a rolling upgrade never
receives a header it cannot interpret.

`GET /status` always emits `fresh`, `serveLocal` and an `egress` object, and keeps
the older `ok`, `headroom`, `ageSeconds`, `error`, `windows`, `draining`, `id`,
`role`, `key`, `binding` and `spend` fields. `ok` still means "a usage snapshot
exists"; `fresh` says that snapshot is newer than `status_max_age_seconds`.
`egress` reports `ok`, `consecutiveFailures`, `cooling`, and the last success,
failure and cooldown times; `serveLocal` is false while that cooldown is live.
A missing field on an older peer means usable, so a mixed cluster keeps working.

Usage is refreshed in the background every `status_refresh_seconds` (default
120), independent of placement. A snapshot older than `status_max_age_seconds`
(default 300) is stale and is skipped by placement, both here and at a peer.
A peer's cached status is reused for the smaller of 20 minutes and
`status_max_age_seconds`. Only a transport failure before the request write was
attempted (dial, DNS or TLS handshake) starts the egress cooldown after
`egress_failure_threshold` (default 3) consecutive failures; a failure after a
write attempt is neither retryable nor counted, and the cooldown lasts
`egress_cooldown_seconds` (default 60). Before the cooldown is even involved, a
pre-connect failure is retried on the same account for up to 45 seconds
(exponential backoff from 0.5s, capped at 5s, bounded by the request's own
deadline), because no byte reached the upstream: a recovered retry serves
without a summary or a move, and only a window that runs out reports the marked
`503`. An upstream HTTP response, including a
5xx or 429, counts as an
egress success and is never marked retryable. A marked local failure answers
`503` with `X-Fluffle-Not-Served` and `X-Fluffle-Egress-Failed` on a relayed
request, so the entry retries one other hub once; a client-facing local error
carries no internal markers. This is status/placement/egress plumbing only: it
does not change compaction, the provider fallback chain, or DNS resolution.

The `provider` block is a clean break from the old top-level `upstream` and
`path_prefix`. Update the binary and every config together: an old binary
ignores `provider`/`providers` and still uses its built-in upstream, while a new
binary rejects a config with neither `provider` nor `providers`. Every node and
the hub also need the same primary/first-provider `session_header`, because it
is the affinity key the hub reads and the node rewrites; a fallback provider
entry may name a different `session_header` for its own outbound request. A
`providers` list is accepted on both nodes and hubs; the old binaries do not
understand it, so roll out the binary before switching a config to
`providers`.
