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
| Same session later | sticks to its owner hub; only a plan-spent `429` moves it, and a hub-owned session also fails over when its owner hub is unreachable |
| Context collapses (>50%) | that conversation compacted; the session stays on its account |
| A plan is spent (`429`) | the session may move to another account, or once to the other hub |
| Burst rate limit (`rate_limit_error`) | passed through unchanged; waiting clears it |
| Owner hub down/unhealthy | the node promotes the other hub, advances the epoch, and keeps the `Home`/`Served-By` hint; the old hub never reclaims |
| A session moves | the receiving account gets a summary when one can be made; if every provider and the fallback fail, the request is refused with `503` and the original prefix is never forwarded |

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
configuration). Providers are tried in order with their own quota floor and
input limit, and the first success ends the chain. If every provider fails, the
hub falls back by default to its own OpenCode Go key and `hy4-flash`; that sends
the summarized conversation text to the hub's Go account, which the startup and
request logs warn about and `/status.compact` reports. Set
`compact.go_fallback.enabled` to `false` to disable it. A moved request whose
chain and fallback both fail is refused with `503`; the original prefix is never
forwarded. The previous single-provider `compact` block is still accepted.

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
`provider` block in its config names the base URL, session header, usage
endpoint and usage key.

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
move), `X-Fluffle-Owner`/`Epoch`/`Home` (the session's owner and its failover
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
ignores `provider` and still uses its built-in upstream, while a new binary
rejects a config without `provider`. Every node and the hub also need the same
`session_header`, because it is the affinity key the hub reads and the node
rewrites.
