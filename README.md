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
laptop ──TLS──▶ hub (public) ──▶ upstream
node-c ──TLS──▶ hub
```

## How it behaves

| Moment | What happens |
|---|---|
| New session | placed on the node with the highest deadline pressure (see below) |
| Same session later | stays on that node; only a cold point moves it |
| Context collapses (>50%) | that conversation compacted, so the session may move |
| A plan is spent (`429`) | the session may move to another account |
| Burst rate limit (`rate_limit_error`) | passed through unchanged; waiting clears it |
| A session moves | the receiving account gets a summary when one can be made; if the summarizer is low or fails, the original prefix is forwarded instead |

Deadline pressure is `pace = (target − monthly used) / days until reset`. A node
that must spend to reach `target` before its reset attracts traffic; one that is
already there does not. The hub applies the same score to itself and to every
node connected to it, so a request arriving from a node is placed globally, not
just locally.

A node compares itself with every account its hub can place on, not with the
hub's own key: the hub answers `GET /status?pool=1` with its own status and
each connected node's. A relayed request also comes back marked with the node
that really served it, so the entry node logs `router: laptop -> hub -> node-c
answered 200` rather than naming the gateway that only forwarded it. An older
hub returns its usual status for the pool query, and the node falls back to
comparing the gateway alone.

The summary that stands in for a moved conversation is cached per conversation
(up to a few prefixes each, LRU bounded by `compact.cache_size`), so later turns
reuse it instead of calling the summariser again. A subagent has its own
conversation id even though it shares its parent's affinity id, so its short
prompt neither replaces the parent's summary nor looks like a compaction.

A node rejoins its hub on its own after a drop, with a backoff, and serves
locally with its own key while the tunnel is down.

## Client identity

Upstreams must see the identity of the node that serves a request, never the
identity of the client that originated it. On every egress the edge rewrites:

```text
User-Agent: opencode/<build>/<version>/<client>
X-Opencode-Client: <client>
```

Session, project and affinity headers are left untouched. The version comes
from the first usable source:

1. `client_identity.version`, or a JSON file named by `metadata_path`
2. read-only installation metadata (OpenCode Desktop's version file, npm/Bun
   package manifests, or a sidecar next to the binary)
3. a stable GitHub release selected `lag` versions behind latest
4. `client_identity.fallback_version`

Nothing executes `opencode` or a package manager. The GitHub lookup runs in the
background and is cached for `refresh_hours`; while it is unavailable the node
uses the fixed fallback. The real client User-Agent has no platform segment, so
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
internal/health/  pace, usability, the move policy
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
than by a synthetic header. Internal headers are `X-Fluffle-Moved`, which marks
a quota move so the hub summarizes it, and `X-Fluffle-Want-Served-By` /
`X-Fluffle-Served-By`, which let the entry node log the node that really served
a request. The old `X-Trinity-*` names are still read and written while older
nodes are connected. Remove the legacy names once every node runs this build.

The `provider` block is a clean break from the old top-level `upstream` and
`path_prefix`. Update the binary and every config together: an old binary
ignores `provider` and still uses its built-in upstream, while a new binary
rejects a config without `provider`. Every node and the hub also need the same
`session_header`, because it is the affinity key the hub reads and the node
rewrites.
