# Fluffle deployment

Fluffle is the project name. The running deployment still uses the pre-rename
service names (`TrinityNode`, `trinity-node`, `trinity-hub-b`); the binary names
differ per host: `fluffed.exe` on the laptop, `noded-linux-amd64` on hub A and
node-c, and `fluffled-linux-amd64` on hub B.

## Current deployment

Deployed 2026-12-07 11:38 CST from `f4c412a` (OpenCode-shaped session ids and
gzip on relayed egress, outbound IPv4 fallback, sealed keys, move-only
compaction with a bounded per-session summary cache, 429 classification,
routing parameters in configuration, automatic rejoin after a hub restart,
dual-hub mesh, and hub-side placement by pace across itself and every connected
node).

| Where | Binary | SHA256 | Started by |
|---|---|---|---|
| laptop | `bin\fluffed.exe` | `D962F393…27EF79` | scheduled task `TrinityNode` (`run-node.cmd`), config `tmp\node-live.json` |
| hub A, 101.200.36.237 | `~/trinity/noded-linux-amd64` | `E469B3AF…0A9002` | cron `@reboot` with `setsid`, log `~/trinity/hub.log` |
| hub B, 101.42.239.160 | `~/trinity/fluffled-linux-amd64` | `E469B3AF…0A9002` | systemd `trinity-hub-b.service` |
| node-c, intranet | `/home/trinity/trinity/noded-linux-amd64` | `E469B3AF…0A9002` | user unit `trinity-node.service`, linger on |

The three Linux processes run the same build. Each node keeps its own key on its
own disk; the tunnel only carries requests.

A node rejoins its hub on its own: when the tunnel ends it retries with a
backoff (1s doubling to 30s) and swaps in a fresh router. While the tunnel is
down it serves locally with its own key instead of failing. A hub restart is
therefore invisible after about half a second.

Rollback: the previous builds are kept beside the live ones. Stop the process,
move the `.prev` file back over the live name, start it the same way.

| Where | Previous build |
|---|---|
| laptop | `bin\fluffed.exe.prev` (`042F8D22…`); older: `bin\fluffed.exe.pre-9` (`7507E8C4…`), `bin\noded.exe.prev` (`F9696D5E…`) |
| hub A | `~/trinity/noded-linux-amd64.prev` (`15f65a8a…`) |
| hub B | `~/trinity/fluffled-linux-amd64.prev` (`15f65a8a…`) |
| node-c | `/home/trinity/trinity/noded-linux-amd64.prev` (`3cf537db…`) |

Restart commands: laptop stop/start the `TrinityNode` task; hub A
`pkill -f '^./noded-linux-amd64'` then `setsid ./noded-linux-amd64 -config
config.json >> hub.log 2>&1`; hub B `sudo systemctl restart trinity-hub-b`;
node-c `systemctl --user restart trinity-node`.

Verified on the 2026-12-07 deployment: all four `/status` endpoints return
`ok:true`; hub A's log shows `hub-b`, `node-c` and `laptop` reconnecting after
the restart; a new session from the laptop is placed on hub A across the hub
link and returns 200; node-c serves relayed requests with `forwarded=true`.

Rebuild and redeploy:

```sh
go build -o bin/fluffled.exe ./cmd/fluffled                                  # laptop
GOOS=linux GOARCH=amd64 go build -o bin/noded-linux-amd64 ./cmd/fluffled     # hub A, node-c
GOOS=linux GOARCH=amd64 go build -o bin/fluffled-linux-amd64 ./cmd/fluffled  # hub B
```

The build target is `fluffled`. The running services keep their pre-rename
names, so deploy each build under the file name its service already uses:
`bin\fluffed.exe` on the laptop, `noded-linux-amd64` on hub A and node-c, and
`fluffled-linux-amd64` on hub B.

```sh
# hub A (setsid, cron @reboot)
scp bin/noded-linux-amd64 zhangyz@101.200.36.237:trinity/noded-linux-amd64.new
ssh zhangyz@101.200.36.237 'cd ~/trinity && chmod +x noded-linux-amd64.new && \
  cp -p noded-linux-amd64 noded-linux-amd64.prev && mv noded-linux-amd64.new noded-linux-amd64 && \
  (pkill -f "^./noded-linux-amd64" || true) && sleep 1 && \
  setsid ./noded-linux-amd64 -config config.json >> hub.log 2>&1 < /dev/null &'

# hub B (systemd)
scp bin/fluffled-linux-amd64 ubuntu@101.42.239.160:trinity/fluffled-linux-amd64.new
ssh ubuntu@101.42.239.160 'cd ~/trinity && chmod +x fluffled-linux-amd64.new && \
  cp -p fluffled-linux-amd64 fluffled-linux-amd64.prev && mv fluffled-linux-amd64.new fluffled-linux-amd64 && \
  sudo systemctl restart trinity-hub-b'
```

On the laptop, stop `TrinityNode`, copy the new build over `bin\fluffed.exe`,
and start the task again. For node-c, copy `bin/noded-linux-amd64` through the
hub (`scp -P 22022 -i ~/.ssh/id_intranet ... trinity@127.0.0.1:trinity/`), swap
it the same way, then `systemctl --user restart trinity-node`.

## Sealed keys

A credential file may stay plain, or be sealed with a passphrase. Seal it once:

```sh
TRINITY_KEY_PASSPHRASE='...' go run ./cmd/keytool -in key.txt -out key.enc
```

Point `key_file` (and each `compact.providers[].key_file`) at the sealed file and give the node
the same passphrase in `TRINITY_KEY_PASSPHRASE`. Windows:

```powershell
schtasks /Change /TN "TrinityNode" ...   # set the variable for the task
```

The file holds a `trinity-key-v1` header, a PBKDF2 salt, an AES-GCM nonce and
the sealed key; the passphrase itself is never written to disk. The header and
the `TRINITY_KEY_PASSPHRASE` variable keep their old names so existing sealed
files and scheduled tasks keep working. A plain file is still accepted, so
sealing is opt-in per node.

## Where sessions run

Routing scores an account by how fast it must spend to reach `target` before its
monthly reset, not by raw headroom:

```json
"target": 0.9,
"status_refresh_seconds": 120,
"status_max_age_seconds": 300,
"egress_failure_threshold": 3,
"egress_cooldown_seconds": 60,
"stay_bonus": 0.15,
"home_bonus": 0.05,
"move_slope": 2.0,
"move_cap": 0.85
```

Usage is refreshed on its own `status_refresh_seconds` schedule, with no request
needed. A snapshot older than `status_max_age_seconds` is stale: it is shown as
`fresh:false` and skipped by placement. After `egress_failure_threshold`
consecutive pre-connect upstream transport failures, the account reports
`serveLocal:false` and the edge refuses before dialing for
`egress_cooldown_seconds`; a later success recovers it without a restart. A
pre-connect failure is retried on the same account for up to 45 seconds before
it counts at all: no byte reached the upstream, so a retry is safe and a
recovered request is served without a summary or a move. Only a retry window
that runs out answers with the marked `503` that sends the session elsewhere.
Any upstream HTTP response (5xx and 429 included) is an egress success. When a
process has several configured providers, an upstream `429` additionally marks
that provider cooling and falls over to the next usable provider (see
[Multiple providers](#multiple-providers)).

`stay_bonus`, `home_bonus`, `move_slope` and `move_cap` are still parsed so an
existing config loads, but they no longer affect placement or moves: the weighted
pace draw below replaced the probabilistic move decision. A new session draws a
reachable hub as its owner, weighted by pace; the owner draws the serving account
from its pool, including the entry node, weighted by pace, with the highest-pace
account doubled. An existing session only moves when its plan is spent, or, for
a session owned by a hub, when its owner hub becomes unreachable; a client-side
context collapse keeps the same account.

A request that reaches the hub from a node is placed there too: the hub scores
itself and every connected peer by pace and draws by weight. A new session may
be drawn on the entry node itself; the hub then tells it to serve locally with
its own key instead of relaying it back. It remembers the choice (up to 8192 sessions, first in first out).
A peer's status is read over its own tunnel with `GET /status`, so a node serves
its whole mux over the tunnel, not only the proxy.

## When a move is summarized
A session keeps its full prefix while it stays on the account serving it. When
the router moves an existing session to another account for any reason other
than a rate or allowance limit — the owner hub is unreachable, the serving link
is lost, a restored or unknown account is re-placed, a peer fails without a
`429` — the next account gets a summary plus the recent turns instead.

A rate or allowance switch is the exception. When the old account is unusable
because of a burst or plan-spent `429`, an OpenDesign five-hour block, or a
weekly-full window, and the switch crosses OpenCode and another provider in
either direction, the conversation is forwarded as it stands: a cached summary
is reused, a never-summarized conversation stays raw, and no summariser runs.
This covers the node's same-request retry, a blocked local provider on the next
turn, the hub's next-turn re-placement and its in-request fallback after a peer
`429`. Later turns on the new account stay raw while it is usable; only a later
move for a non-rate-limit reason summarizes again. An older hub that ignores the
new `X-Fluffle-Direct-Switch` marker still sees `X-Fluffle-Moved` and summarizes,
so a rolling upgrade keeps working.

A model switched by hand in the client is not a move: the session arrives at the
router for the first time and keeps its full conversation.

The summariser is an ordered chain: MiniMax `DeepSeek-Flash` behind its quota
probe, then OpenDesign `deepseek-v4.1-flash-1214`, then the hub's own OpenCode Go
key with `deepseek-v4.1-flash` (see Compaction below).

```json
"compact": {
  "providers": [
    {
      "name": "minimax",
      "base": "https://api.minimaxi.com/v1",
      "model": "DeepSeek-Flash",
      "key_file": "minimax.txt",
      "quota_floor": 0.2,
      "max_input_tokens": 500000
    },
    {
      "name": "open-design",
      "base": "https://amr-link.open-design.ai/v1",
      "model": "deepseek-v4.1-flash-1214",
      "key_file": "open-design.key",
      "quota_floor": 0,
      "max_input_tokens": 500000
    }
  ],
  "go_fallback": {
    "enabled": true,
    "model": "deepseek-v4.1-flash",
    "max_input_tokens": 500000
  },
  "keep_recent": 8,
  "cache_size": 256
}
```

Three fixed nodes: one hub (the cloud server) and the clients that spill to it.

```
laptop ──TLS──▶ hub (cloud) ──▶ upstream
node-c ──TLS──▶ hub
```

Each node holds its own upstream key. A node only sends traffic elsewhere when
its own allowance falls under `spill_below`; the hub then uses its own key or
hands the request to the next peer.

## 1. Build

```sh
go build -o bin/fluffled ./cmd/fluffled
```

Copy `bin/fluffled` to every machine. Only the daemon binary is needed at
runtime. The standing deployment still installs it as `noded` so the existing
unit and task keep working.

## 2. Config

Every node needs a `session_salt`: 32 random bytes as hex. It must never change,
or every spilled session loses its prompt cache.

`provider` replaces the old top-level `upstream` and `path_prefix`. A config
without it fails at startup with a message pointing at `config.example.json`;
copy that block and fill in the upstream's address, session header, usage
endpoint and usage key. `base_url` is scheme and host only. `path_prefix` is
prepended to the path the client sends: a client whose base URL ends in `/v1`
already sends `/v1/...`, so leave `path_prefix` empty for a standard
OpenAI-compatible upstream and use it only for an extra vendor path. Any path on
the quota endpoint goes in `usage_url`.

Every node and the hub must use the same primary/first-provider `session_header`.
It is the key the hub uses for affinity and the node uses to derive a relayed
session id, so a mismatch silently loses both. A fallback provider entry may
declare a different `session_header`; the selected provider's own header is
written on its outbound request with a conversation id. The provider block is a
coordinated deploy: update the binary and the config together. An old binary
ignores `provider` and would still use its built-in upstream, so do not put a
new upstream credential in the config until the new binary is in place.

`auth_scheme` defaults to `Bearer` when it is omitted. Set it to `""` when the
upstream expects the raw key, for example `"auth_header": "X-API-Key",
"auth_scheme": ""`. `extra_headers` is sent on inference and usage requests; it
may not replace the configured auth or session header or any hop-by-hop header.

The usage endpoint, when configured, must return the three windows the router
uses:

```json
{"usage":{"rolling":{"percent":0},"weekly":{"percent":4},"monthly":{"percent":56}}}
```

`usage_key` names the allowance object in inference responses, not the window
names in this response. Set `usage_url` and `usage_key` to `""` (or omit them)
for an upstream with no quota endpoint or no per-request allowance object. The
node then serves traffic locally without quota-based placement.

```sh
# Linux
openssl rand -hex 32
# Windows PowerShell
-join ((1..32) | % { '{0:x2}' -f (Get-Random -Maximum 256) })
```

`key.txt` holds the node's own upstream credential, one line, nothing else.
Keep it out of version control.

### Multiple providers

A node or hub can list upstreams in priority order with `providers` instead of
the single `provider` + top-level `key_file` form. Entries are tried top to
bottom; each has its own local `key_file` (plain or sealed), route and auth
settings, optional `usage_url`/`usage_key`, optional `model`, and optional
`cooldown_seconds` (default 60). Setting both `provider` and `providers` (or a
top-level `key_file` with `providers`) is rejected at startup. The legacy single
`provider` form stays valid and behaves as before.

`config.multi-provider.example.json` shows OpenDesign (Open Design Go) first
and OpenCode Go as fallback:

```json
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
```

Keep the real keys in local files such as `open-design.key` and
`opencode-go.key` only (mode `0600`, never committed). Each provider reads only
its own file through the existing `ReadSecret` path; no provider key appears in
logs, `/status`, hub handshakes or requests to another provider.

On a hub the shipped priority is MiniMax `DeepSeek-Flash` → OpenDesign
`deepseek-v4.1-flash-eco` (only on a hub that holds `open-design.key`) →
OpenCode Go. MiniMax's node entry uses `base_url: "https://api.minimaxi.com"`,
an empty `path_prefix` (the client's OpenAI path already carries `/v1`),
`model: "DeepSeek-Flash"`, `request_encoding: "auto"` and its own
`minimax.txt`. The laptop and node-c do not carry the MiniMax key or entry.
`config.hub.example.json` is the complete hub example.

How selection behaves:

- **Priority.** New sessions/conversations and cold points pick the first usable
  provider in array order. A lower-priority provider is not contacted while a
  higher-priority usable one serves.
- **Weekly full.** With a fresh polled usage snapshot (`usage_url`), a provider
  is skipped when `weekly.percent >= 100` or the weekly window is
  exhausted/depleted/no remaining. A provider without `usage_url` (Open Design
  Go has no documented public usage JSON endpoint), a missing weekly field, or
  a stale snapshot does not trigger weekly fallback. Existing headroom /
  `spill_below` thresholds do not trigger provider fallback.
- **Rate limit (429) and wallet/quota exhausted (402).** Any upstream HTTP 429
  from the selected provider marks it cooling: deadline honors a valid
  `Retry-After`, otherwise `cooldown_seconds` (default 60s). HTTP 402 wallet or
  quota exhaustion cools the provider the same way. The buffered request is
  transparently
   retried on the next usable provider so the client can still get `200`. If the
   last/only provider returned the 429 or 402, that response is passed through
   after recording the cooldown. A pre-connect transport failure also moves to
   the next usable provider.
- **OpenDesign limit classification.** For `open-design`, 429/400 responses on
  real inference traffic are classified from the inference status, headers and a
  bounded body prefix (no console/session calls, no local 7-day quota math).
  Short-term/concurrency
  limits (`rate_limit_error`, burst/concurrency wording, or unknown/empty
  bodies) only cool and fall back, never long-block, even with a long
  `Retry-After`. Explicit window/quota-exhaustion signals (`model_window_limit`,
  `model_limit_exceeded`, `quota_exceeded`, explicit window/quota-exhausted
  wording) start the long block and record a cooldown. On HTTP `400` the window
  error code is the signal (`Retry-After` optional); other 400s keep the normal
  invalid-request fallback or pass-through. The block duration prefers a valid
  `Retry-After` (delta-seconds or HTTP-date), then a body `retryAt`/`retry_at`
  RFC3339 value (top-level or under `error`), else
  `open_design_block_seconds` (default 18000 / five hours); a positive upstream
  wait is exact even when shorter than five hours, and invalid/past values fall
  back to the default. The last/only provider's 400 window response is passed
  through as upstream 400 after recording block and cooldown. OpenDesign
  429/400 logs include provider, status, branch, sanitized truncated body,
  `Retry-After` value/state, and block/cooldown durations and deadlines, with
  configured keys, base URLs and credential tokens redacted.
- **Recovery.** When a cooldown expires or a fresh usage poll is no longer
  weekly full, the provider is usable again and new sessions/cold points pick it
  again; `/status` clears `cooling`/`weeklyFull` and logs record the recovery.
- **Session stickiness and cold points.** A session sticks to its selected
  provider while usable, even after the preferred provider recovers. If it falls
  back, it stays on the fallback provider until the fallback becomes unusable or
  a cold point arrives: a new session, a new conversation under the same
  affinity, or a context compaction (conversation shrinks more than half). At a
  cold point priority is re-evaluated and the session returns to the preferred
  provider if usable.
- **Model.** A provider with `model` set rewrites the top-level `model` of
  outbound JSON request bodies (non-JSON bodies are passed through); without it
  the client's model is forwarded with one normalization: a recognized strategy
  id (`deepseek-v4.1-flash-opendesign` or `deepseek-v4.1-flash-opencode`)
  becomes the base `deepseek-v4.1-flash`, while the base and unknown models stay
  unchanged. The three model ids select the placement strategy described under
  hub placement.
- **Session headers.** Routing affinity still uses the primary/first provider's
  `session_header` cluster-wide; the selected provider's own `session_header` is
  written on its outbound request so a fallback with a different header still
  receives a conversation id.
- **All unavailable.** If no provider is usable before sending, the request
  returns a readable HTTP `503` naming each provider and reason, and no upstream
  is dialed.

`providers` is accepted for both `node` and `hub` roles; hub compaction's
`go_fallback` uses the configured `opencode-go` provider's route settings and key
(or the legacy provider on a single-provider hub), never whichever provider is
first; a hub with no `opencode-go` entry disables the fallback. The local
provider chain runs in the edge whenever that process serves a request and no
hub-selected provider hint applies; a node still spills to hubs exactly as
before.

### Hub provider-account placement and OpenDesign

Each configured provider deployment is an independent hub placement account
for example `laptop/open-design` and `laptop/opencode-go`, discovered from the
additive `/status` `providers[]` list. A minimal legacy single-provider node
with no explicit `provider.name` emits no `providers[]` list and stays one
node-level account with no provider hint; an explicitly named legacy provider
exposes its named provider account. When a hub selects an account it
sends an internal provider hint on the request (or on the serve-local answer)
so the target node or hub edge serves exactly that provider, not its local
priority chain; the hint is never exposed to clients or upstreams.

While at least one OpenDesign (`name: "open-design"`) account is usable, new
session first placements use an explicit time-share rule: OpenDesign ignores
OpenDesign pace/headroom/target/weekly-full because its sole goal is exhausting
weekly quota, and the remaining share uses the original pace-weighted draw over
all non-OpenDesign accounts including `laptop/opencode-go`. No separate numeric
10x weight is applied. By Beijing time (fixed UTC+8, no DST), the peak windows
`[09:00, 11:00)` and `[14:00, 18:00)` use `open_design_peak_share` (default
0.95) and all other hours use `open_design_offpeak_share` (default 0.50). Both
shares can be set in the hub configuration (values in `(0, 1]`). When
OpenDesign is blocked or absent, placement is 100% the original non-OpenDesign
pool. Local fallback after a peer failure uses the same time-share rule.

Two time-independent strategies are selected by the request's top-level model
and apply to every placement decision the request makes (first placement,
re-placement/failover, the hub's own fallback, and a node's cold/new local
selection). `deepseek-v4.1-flash-opendesign` prefers any usable `open-design`
account at every hour; `deepseek-v4.1-flash-opencode` prefers any usable
`opencode-go` account or provider-less legacy node/hub account. Neither draws
from the Beijing share: OpenDesign priority keeps the uniform OpenDesign draw,
OpenCode priority keeps the pace-weighted draw over that family, and each falls
back to the remaining usable accounts by the original pace weights when its
family is unusable. The base `deepseek-v4.1-flash` keeps the default behavior.
The strategy travels in the request body, so it reaches a hub through a node or
peer hub without an extra header; a warm sticky session stays put, and a model
switch alone is not a move. Roll nodes and hubs, and merge the local client
configuration, after the change is merged.

An OpenDesign window/quota-exhaustion `429` or `400` on real inference traffic
blocks that provider account (`node/open-design`) until the effective deadline:
a valid `Retry-After` header (delta-seconds or HTTP-date), else a body
`retryAt`/`retry_at` RFC3339 timestamp, else `open_design_block_seconds`
(default 18000 / five hours). A positive upstream wait is honored exactly even
when shorter than five hours; the same request still transparently retries the
next provider, and the last/only provider's 400 window response is passed
through as upstream 400 after recording the block. A short-term or concurrency
`429` on real inference traffic (for example `rate_limit_error`,
burst/concurrency wording, or an unknown/empty body) only cools the provider and
falls back without blocking it. Other OpenDesign
accounts on other nodes or the hub stay independent and usable according to
their own state. Hubs promptly receive the window-exhaustion block report with
the effective deadline, stop assigning the blocked account for new sessions,
re-placement and serve-local grants, and re-place existing hinted sessions on
that account under the normal summarize/move rules; a short-term 429 sends no
block event. A later turn of a locally served OpenDesign session after the
block is handed to a hub for that not-kept and summarize/move or refusal
handling rather than served raw by another local provider. Shared block/probe
state is replicated between peer hubs (in memory) and reconciled on change,
reconnect and periodic sync. After expiry a hub sends a probe control message
to the OpenDesign host over the tunnel; communicating hubs deduplicate it with a
shared claim. The host runs one minimal OpenAI-compatible chat completion with
OpenDesign's own base URL, path prefix, model, auth, extra headers and key file
in an ephemeral probe session that does not touch client stickiness. A 2xx
from a probe claimed against the current block clears the block and resumes
time-share placement; a result from an older block generation is discarded so
it cannot clear a newer block. A probe response's own body and `Retry-After` are
not classified: any non-2xx, transport error or timeout keeps it
blocked and schedules the next probe one block interval after the failed probe
completes. `open_design_probe_timeout_seconds` bounds the probe (default 10).
OpenDesign block state is not persisted across a simultaneous full-cluster
restart.

`GET /status` keeps all existing top-level fields (the top-level snapshot comes
from the first provider with a usage endpoint, or the legacy/primary provider
when that is the only one) and adds `activeProvider`, `fallbackReason`, and
`providers[]` with `name`, `order` (1 is highest priority), `model`, `usable`,
`active`, `cooling`, `cooldownUntil`, `weeklyFull`, `headroom`, `windows`, `ok`,
`fresh`, `error`, `reason`, `lastSelectedAt`, `selections` and, on the active
fallback provider, `fallbackReason`. OpenDesign providers add `blocked`,
`blockedUntil`, `nextProbeAt`, `lastProbeResult`, `lastProbeError`,
`lastProbeAt`, `probeAttempts` and `recoveredAt`. `/status` also adds
`openDesign` (shared account block/probe state on hubs, local state on nodes)
and, on hubs, `placement` with the last decision's `rule`, `branch`,
`selected`, `providerAccount` and `providerHint` (`rule` is `time-share`,
`original`, `open-design-priority` or `opencode-priority`). Logs name provider
selection, every fallback/skip reason (`weekly_full`, `rate_limited`,
`open_design_blocked`, `egress_failure`/`unavailable`), the placement
rule/branch/target/hint (with the Beijing share/window only for `time-share`),
probe claims/results and recovery, never credentials.

The client keeps pointing at the local Fluffle router
(`http://127.0.0.1:8787/v1`, or the node's own port) with a placeholder key, so
no CC Switch is needed: Open Design Go and OpenCode Go are just ordered
upstreams behind the local router.

### Hub

```json
{
  "id": "hub-a",
  "role": "hub",
  "cluster_id": "<same 32-byte hex on every machine>",
  "listen": "127.0.0.1:8787",
  "providers": [
    {
      "name": "minimax",
      "base_url": "https://api.minimaxi.com",
      "path_prefix": "",
      "session_header": "X-Opencode-Session",
      "request_encoding": "auto",
      "usage_url": "",
      "auth_header": "Authorization",
      "auth_scheme": "Bearer",
      "key_file": "minimax.txt",
      "model": "DeepSeek-Flash",
      "cooldown_seconds": 60
    },
    {
      "name": "open-design",
      "base_url": "https://amr-link.open-design.ai",
      "path_prefix": "",
      "session_header": "X-Opencode-Session",
      "request_encoding": "auto",
      "usage_url": "",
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
  ],
  "key_id": "hub-a-go",
  "session_salt": "<hex>",
  "spill_below": 0.15,
  "client_identity": {
    "mode": "auto",
    "version": "",
    "platform": "",
    "build": "",
    "metadata_path": "",
    "lag": 2,
    "fallback_version": "2.4.3",
    "refresh_hours": 24
  },
  "forward_listen": "0.0.0.0:9443",
  "admin_token": "<optional drain token>",
  "peers": [
    { "id": "laptop", "kind": "node", "token": "<random>" },
    { "id": "node-c", "kind": "node", "token": "<random>" }
  ],
  "tls_cert": "hub-cert.pem",
  "tls_key": "hub-key.pem",
  "compact": {
    "providers": [
      {
        "name": "minimax",
        "base": "https://api.minimaxi.com/v1",
        "model": "DeepSeek-Flash",
        "key_file": "minimax.txt",
        "quota_floor": 0.2,
        "max_input_tokens": 500000
      },
      {
        "name": "open-design",
        "base": "https://amr-link.open-design.ai/v1",
        "model": "deepseek-v4.1-flash-1214",
        "key_file": "open-design.key",
        "quota_floor": 0,
        "max_input_tokens": 500000
      }
    ],
    "go_fallback": {
      "enabled": true,
      "model": "deepseek-v4.1-flash",
      "max_input_tokens": 500000
    },
    "keep_recent": 8,
    "cache_size": 256
  }
}
```

The MiniMax provider and compact entry go on the hubs only. A hub that does not
hold `open-design.key` omits that provider and compact entry and runs
MiniMax → OpenCode Go. The laptop and node-c keep their OpenDesign → OpenCode Go
chain and their own keys; never copy a MiniMax key to them.

The first run creates the certificate and prints its fingerprint:

```
hub certificate fingerprint: d32e52ff324a29d853461b38f5066dfa513f63fdf3656c6ddefa32ee7caae758
```

Copy that value into the matching entry of each node's `hubs[].fingerprint`, and
into the hub peer's `fingerprint` on the other hub.

### Node

```json
{
  "id": "laptop",
  "role": "node",
  "cluster_id": "<same 32-byte hex on every machine>",
  "listen": "127.0.0.1:8787",
  "provider": {
    "name": "upstream",
    "base_url": "https://upstream.example.com",
    "path_prefix": "",
    "session_header": "X-Session-Id",
    "usage_url": "/v1/usage",
    "usage_key": "provider",
    "auth_header": "Authorization",
    "auth_scheme": "Bearer"
  },
  "key_file": "key.txt",
  "key_id": "laptop",
  "session_salt": "<hex>",
  "session_state_file": "session-state.jsonl",
  "spill_below": 0.15,
  "client_identity": {
    "mode": "auto",
    "version": "",
    "platform": "",
    "build": "",
    "metadata_path": "",
    "lag": 2,
    "fallback_version": "2.4.3",
    "refresh_hours": 24
  },
  "hub": {
    "addr": "hub.example.com:9443",
    "token": "<same token the hub lists for this id>",
    "fingerprint": "<hub fingerprint>"
  }
}
```

`session_state_file` is where the node persists the affinity ids it has placed,
so a restart or an evicted session record still moves a known conversation
instead of first-placing it raw on another account. It defaults to
`session-state.jsonl`; the file is created on first start and is ignored by an
older build.

An empty `fingerprint` still encrypts, but does not authenticate the hub. A
`hubs` list requires one; only the legacy single `hub` block is allowed to omit
it.

### Client identity

Every node presents its own OpenCode identity to upstreams. The defaults are
shown above: `mode: auto` finds a local installation without executing it,
otherwise selects a stable GitHub release `lag` versions behind latest, and uses
`fallback_version` when that lookup fails. `build` is the User-Agent channel
segment (`latest` by default), and `client` defaults to `cli` for a node with no
local information. A deployment agent can write the exact identity instead:

```json
{
  "version": "2.4.5",
  "build": "latest",
  "platform": "windows/amd64",
  "client": "desktop"
}
```

Point `metadata_path` at that file. `mode: fixed` uses `client_identity.version`
and skips discovery; `mode: off` forwards the original client identity and is
only for diagnosis. The real client User-Agent has the form
`opencode/<build>/<version>/<client>` and no platform segment.

## 3. Point an OpenAI-compatible client at the node

OpenCode is one example; any client that speaks the OpenAI chat API works. Its
`baseURL` must end with the node's `/v1` path, and its `apiKey` is a placeholder
the node replaces with its own key.

```jsonc
{
  "provider": {
    "fluffle": {
      "npm": "@ai-sdk/openai-compatible",
      "options": { "baseURL": "http://127.0.0.1:8787/v1", "apiKey": "local" },
      "models": {
        "deepseek-v4.1-flash": {},
        "deepseek-v4.1-flash-opendesign": {},
        "deepseek-v4.1-flash-opencode": {}
      }
    }
  }
}
```

`apiKey` is a placeholder: the node replaces it with its own key. The provider
key is a local label, so an existing client using `trinity` keeps working. All
three model ids share the same upstream parameters; the suffix ones only select
the time-independent OpenDesign or OpenCode Go placement strategy.

## 4. Check it

```sh
curl http://127.0.0.1:8787/status
```

```json
{"key":"laptop","ok":true,"fresh":true,"headroom":0.44,"binding":"monthly",
 "serveLocal":true,
 "egress":{"ok":true,"consecutiveFailures":0,"cooling":false},
 "windows":{"rolling":{"percent":0},"weekly":{"percent":4},"monthly":{"percent":56}},
 "spend":{"requests":12,"allowance":0.0003}}
```

`headroom` under `spill_below` means the node is spilling. `fresh:false` means
the usage snapshot is older than `status_max_age_seconds`, and `serveLocal:false`
means local upstream egress is in a cooldown; either skips the account.

For a multi-provider process, `/status` also includes `activeProvider`,
`fallbackReason` and a `providers` array with each provider's order,
usability, active flag, weekly-full/cooling state, cooldown deadline, quota
windows, headroom, last error/reason and selection counters. `activeProvider`
names the provider that last served a request; `fallbackReason` is set while
that provider is a fallback (for example `weekly_full` or `rate_limited`).

## 5. Run as a service

systemd, on each Linux machine:

```ini
[Unit]
Description=Fluffle node
After=network-online.target

[Service]
WorkingDirectory=/opt/fluffle
ExecStart=/opt/fluffle/bin/fluffled -config /opt/fluffle/config.json
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

The standing deployment keeps the pre-rename `trinity-node` unit and the
`/home/trinity` paths; the block above is for a fresh install.

Windows, as a scheduled task at startup and at logon:

```powershell
$action = New-ScheduledTaskAction -Execute "C:\fluffle\bin\fluffled.exe" `
  -Argument "-config C:\fluffle\config.json"
$triggers = @(
  (New-ScheduledTaskTrigger -AtStartup),
  (New-ScheduledTaskTrigger -AtLogOn)
)
$settings = New-ScheduledTaskSettingsSet `
  -ExecutionTimeLimit (New-TimeSpan -Seconds 0) `
  -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1) `
  -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
Register-ScheduledTask -TaskName FluffleNode -Action $action `
  -Trigger $triggers -Settings $settings
```

A task created with `schtasks /Create` gets a **72-hour** `ExecutionTimeLimit` by
default. Windows terminates the node when that mark passes, and with no restart
policy nothing brings it back: the client then gets `ECONNREFUSED` on the node's
port until someone starts the task again. `-ExecutionTimeLimit (New-TimeSpan
-Seconds 0)` removes the limit; the restart policy covers a crash. Check a
running task with `Get-ScheduledTask` and repair it with `Set-ScheduledTask
-Settings` the same way.

## Routing

Placement and transport are separate: placement picks the account that serves a
session, transport is the path the request takes to reach it.

- **Owner.** A new session draws a reachable, non-draining hub as its owner,
  weighted by pace with the highest-pace hub doubled. The entry node records the
  owner, epoch and home, and the owner draws the serving account from its pool
  (itself, every connected node, the peer hub's key), weighted by pace with the
  highest-pace account doubled. The entry node is in that pool: when it wins,
  the hub tells it to serve locally with its own key instead of relaying the
  request back. If no hub is reachable, the entry node serves locally. A placement
  logs every candidate with `month`, `reset`, `pace`, `headroom` and `usable`,
  then the selected node, its weight and the reason. The entry node logs the full
  session and hop chain, for example
  `router: session=ses_db48... laptop -> hub-a -> node-c answered 200`, and on a
  new placement prints one line with the same candidates, the selected node and
  the reason, for example
  `router: place session=ses_db48... owner=hub-a candidates=[hub-a month=3% reset=2027-01-01 pace=0.0346 headroom=0.97 usable=true; laptop reason=source; status unavailable; node-c month=73% reset=2026-12-12 pace=0.0321 headroom=0.27 usable=true] selected=node-c month=73% reset=2026-12-12 pace=0.0321 headroom=0.27 usable=true reason=weighted pace 0.0321 ...; skipped source laptop`.
  A move adds `move node-c -> node-b old_pace=... new_pace=... reason=...` before
  the candidates. Every forwarded request asks for the result, so a sticky turn
  is reported too when the hub moves it; only a sticky turn the hub keeps and an
  older hub that does not report its placement produce no placement line.
- **Pool.** A hub's pool is itself, every node directly connected to it, and the
  peer hub's own key. It is not recursive: every node is expected to connect to
  both hubs, so there is no need to import the peer's downstream nodes.
- **Existing session.** It stays on its owner hub while that link is healthy.
  A plan-spent `429` moves a locally served session; a hub-owned session also
  fails over when its owner hub is unreachable. A client-side context collapse
  keeps the same account and only resends the conversation it already has.
- **Failover.** When the owner link is down or unhealthy, the node
  promotes the other hub and increments the epoch (`<boot>-<counter>`). The
  request carries `Home` (the old owner) and `Served-By` (the account that last
  answered). A still reachable node key continues on that account with no
  compaction; the dead hub's key or no hint means summarize before another
  account sees the prefix. A lower epoch on the same boot is refused with `409`.
- **No reclaim.** The old hub never takes an existing session back. When it
  returns it re-enters the pool and new sessions may pick it again.
- **Status.** The hub answers `GET /status?pool=1` with its own status, each
  connected node's and the peer hub's, minus the node that asked; a node caches
  that comparison for the smaller of 20 minutes and the configured
  `status_max_age_seconds` (five minutes by default). `GET /status` also exposes
  `id`, `role`, `key`, `draining`, `fresh`, `serveLocal` and the `egress` object.
  The plain shape is the fallback for an older hub, and a missing
  `fresh`/`serveLocal`/`egress` defaults to usable.
- **Path.** A node behind NAT is only reachable through its hub, so the hub
  relays once. A request that arrives over a node's tunnel is identified by
  that authenticated tunnel, not by a header, and is never bounced back and
  forth between two nodes at their limits. When the owner places a request on
  the peer hub's key it sets `X-Fluffle-Hop: 1` and `X-Fluffle-From`; the
  receiving hub serves with its own key and never routes or compacts again
  (`Hop >= 2` is refused). `X-Fluffle-Moved` marks a quota move so the hub
  summarizes it. `X-Fluffle-Direct-Switch` marks a rate-limit switch whose
  conversation keeps its representation; it always travels with
  `X-Fluffle-Moved`, so an older hub still summarizes as before, and both are
  stripped before an upstream or a client sees them. `X-Fluffle-Want-Served-By` asks a relay to report the serving
  node/hub, and `X-Fluffle-Served-By` carries its answer back to the entry node,
  which logs it and strips it before the response reaches the client.
  `X-Fluffle-Want-Placement` asks the owner hub for its placement result, and
  `X-Fluffle-Placement` carries the candidates, the selected node and the reason
  back; the entry node prints it and strips it before the client sees it. A
  hub's own pool-full `429` carries `X-Fluffle-Pool-Full` and is passed through,
  not retried as a moved account. A local pre-connect upstream failure answers
  `503` with `X-Fluffle-Not-Served` and `X-Fluffle-Egress-Failed`; the entry
  retries one other hub exactly once (a first placement stays first, a served
  conversation moves and is summarized), and both failing returns one readable
  `503`, not a loop.

A session that has moved stays where it moved to; only the node serving it can
move it again, using the same rules.

## Compaction

Without it, a spilled session reaches the next upstream account as exactly the
prefix the first account saw. With it, the hub replaces the older turns with a
summary, so the second account normally sees the summary instead of the
original. Fail-closed: a moved request whose summary cannot be made (no
`compact` block, every provider and the fallback failing) is refused with `503`;
the original prefix is never forwarded to the second account. A moved request
with nothing to summarize is the exception: when the whole body is already the
verbatim tail a move forwards raw (`keep_recent` messages or fewer), there is no
earlier prefix to hide, so the body is forwarded unchanged instead of refused —
a client-side compaction that shrinks the conversation is served, not stranded
in a `503` loop. A first placement and a hub-peer egress are never summarized.

A switch forced by a rate or allowance limit (burst or plan-spent `429`,
OpenDesign five-hour block, weekly-full) is also never summarized when it
crosses OpenCode and another provider: the conversation is forwarded as it
stands. A cached summary is reused; a never-summarized conversation stays raw.
This applies to the same-request retry, the next-turn re-placement and the in-
request fallback after a peer `429`; other moves keep the fail-closed rule.

```json
"compact": {
  "providers": [
    {
      "name": "minimax",
      "base": "https://api.minimaxi.com/v1",
      "model": "DeepSeek-Flash",
      "key_file": "minimax.txt",
      "quota_floor": 0.2,
      "max_input_tokens": 500000
    },
    {
      "name": "open-design",
      "base": "https://amr-link.open-design.ai/v1",
      "model": "deepseek-v4.1-flash-1214",
      "key_file": "open-design.key",
      "quota_floor": 0,
      "max_input_tokens": 500000
    }
  ],
  "go_fallback": {
    "enabled": true,
    "model": "deepseek-v4.1-flash",
    "max_input_tokens": 500000
  },
  "keep_recent": 8,
  "cache_size": 256
}
```

- The summary covers a fixed cut and is cached per conversation. Later turns
  resend the same prefix plus new messages, so the cached summary is reused as
  long as that prefix is byte-identical; only a different prefix (a client-side
  compaction) of a conversation that already moved pays for a new summary. A
  subagent shares its parent's affinity id but has its own conversation id, so
  its short prompt neither replaces the parent's summary nor triggers a move.
  That first placement holds only while the affinity's main record is live in
  this process; after a node restart or a session-table eviction the persisted
  set still knows the affinity, so a brand-new child is treated as moved
  (summarized, or refused with `503`). A subagent also has its own owner and
  epoch, so it can run on a different node or hub from its parent and does not
  follow the parent when the parent moves.
- The rewrite stays on for a conversation that moved: the node marks its later
  turns and the hub reuses or rebuilds the summary, so the original prefix does
  not come back even after the cache evicts it. Move and placement state are per
  conversation: a new subagent conversation under the same affinity is a first
  placement and is not summarized. That holds while the affinity's main record
  is live in this process; after a node restart or a session-table eviction the
  child is treated as moved like any restored conversation (summarized, or
  refused with `503`). A served subagent stays on its account; if
  that account is gone and the conversation cannot be summarized, the request is
  refused and the parent can start a new subagent. A legacy node, or a client
  without a conversation id, falls back to the session id and therefore behaves
  session-level. Per-conversation hint/move bookkeeping is bounded (64 serving
  hints and 256 moved/sent entries per session).
- `providers` is an ordered chain, tried top to bottom. A provider is used only
  when its quota probe passes and its summary succeeds; the first success ends
  the chain, so no later provider is contacted. The shipped hub chain is MiniMax
  `DeepSeek-Flash` (probe, floor 0.2) → OpenDesign
  `deepseek-v4.1-flash-1214` (no probe, floor 0; list it only on hubs that hold
  `open-design.key`) → OpenCode Go `deepseek-v4.1-flash`. Prepend a provider to
  make it preferred.
- Hubs use MiniMax `DeepSeek-Flash` for compaction. Each hub that holds
  the key uses the same MiniMax key: create one key, write it as a single line
  to `minimax.txt`, `chmod 0600` (or seal it, below), copy the same content
  only to the hubs, and never commit it. The laptop and node-c do not receive
  the key and keep their OpenDesign → OpenCode Go traffic chain. Each hub's Go
  key stays only on that machine. To rotate, issue a new MiniMax key, install it
  on every hub, restart each hub (there is no hot reload), then revoke the old
  key.
- If every provider fails (low quota, HTTP error, empty content, timeout), the
  hub falls back by default to its own OpenCode Go key and
  `deepseek-v4.1-flash`. The summarized conversation text is then sent to this
  hub's Go account: the startup log and every fallback WARN say so, and
  `/status.compact.fallback` reports it. Set `"go_fallback": {"enabled": false}`
  for strict privacy; a moved request is then refused with `503` instead of
  reaching the Go account. The fallback uses `go_fallback.max_input_tokens` and
  the configured `opencode-go` provider's own base URL, path prefix, auth
  header/scheme, extra headers and key — never the first provider's — and posts
  to `<base_url><path_prefix>/v1/chat/completions`, the same path the edge uses
  for a client's `/v1/chat/completions` request. A hub whose `providers` list
  has no `opencode-go` entry disables the fallback rather than borrowing another
  provider's route or key. An explicit legacy `go_fallback.model: "hy4-flash"`
  is still honoured.
- `cache_size` bounds that cache. When it is full the least recently used
  conversation is dropped, so memory does not grow with the number of
  conversations.
- `quota_floor` is per provider: the five-hour percentage below which that
  provider is skipped. It defaults to `0.20`; an explicit `0` skips the quota
  probe, which suits a provider that does not expose the MiniMax-shaped
  endpoint. A low quota demotes to the next provider, not straight to `503`.
- `max_input_tokens` is per provider and keeps each summarization call under the
  long-context surcharge. Text above it is split and summarised in parts; the
  fallback splits with its own limit.
- `keep_recent` messages stay verbatim; the cut never lands on a tool result.
- The previous single-provider form (`base`, `model`, `key_file`, `quota_floor`,
  `max_input_tokens`) is still accepted and resolves to one provider named
  `default`. It cannot be combined with `providers`.

A provider must answer the client's quota probe unless its `quota_floor` is
`0`. With no `compact` block, a moved request is refused with `503`; the
original prefix is never forwarded.

Measured on the deployment's summariser endpoint, one percent of the five-hour
window is about 66k tokens below 512k of context, and about half that above it.
A 260k-token session therefore costs roughly 4% of the window per compaction.

## Session state

The node's session table (affinity owner, epoch and the per-conversation
`Served`/`Sent`/`Moved` hints) and the hub's affinity table and compaction
summary cache live in the process. Restarting a process clears those in-memory
records, and the affinity tables evict the oldest entries at 8192 sessions.
The persisted node set and Hub journal let the routing path distinguish new
work from previously exposed conversations after such a loss.

- **The node persists seen affinities.** Each node appends the salted hash of
  every affinity id it places to `session_state_file`
  (`session-state.jsonl` by default, next to the working directory, mode 0600).
  The file is a header line plus one fixed-width `{"h":"..."}` line per affinity,
  so it names no session; a 4096-byte client id still costs one line. An empty
  `<path>.enabled` marker beside it (mode 0600, contents never read) records that
  the feature was enabled, so a file lost after that is not mistaken for a first
  enable. A node restart or the 8192-session table eviction no longer makes a
  known affinity look new: its next conversation is treated as moved, so the
  owner hub summarizes it or refuses with `503` when it cannot. A brand-new
  affinity is still a first placement with `X-Fluffle-New-Conversation: 1`, and a
  new conversation under an already-placed affinity is summarized once after a
  restart. The file is bounded: the newest 16 384 affinities (twice the session
  table) are kept, oldest first, and a larger file is compacted in place with an
  atomic rename.
- **A damaged or lost state file degrades the run.** A missing or empty file is
  created with a fresh header and is not degraded only on first enable, which
  writes the empty `<path>.enabled` marker. A file lost or emptied after that
  (the marker is present) is a lost set: the node writes a fresh header, keeps
  the marker, and runs degraded. A file larger than 8 MiB, or one whose header is
  missing, unparseable or the wrong version, is preserved beside the state file
  as `<path>.corrupt-<unix>` and replaced with a fresh header. A file with a
  malformed data line keeps its valid entries and is compacted, but also
  degrades the run, because the lost line may have held a known affinity. A
  marker that cannot be written also degrades the run, since a later lost state
  file could then be mistaken for a first enable. A runtime write failure — a
  failed append or rewrite while the node serves — records an empty
  `<path>.dirty` marker beside the state file, so the next start is degraded too:
  the file on disk is valid but stale, and every affinity not yet placed is
  treated as moved until a successful full rewrite persists the current set and
  removes the marker. A changed
  `session_salt` also starts a fresh header. In each of those cases the run is
  degraded: for the rest of that process every affinity not yet placed is treated
  as moved (summarized, or `503`), so a damaged cache cannot leak a raw prefix;
  the affinities the file lost stay lost. A file that cannot be read at all (for
  example a permission error) is left in place, persistence is disabled for the
  run, and the run stays degraded the same way. An unusable path — a missing
  parent directory, a permission or stat error, or a directory at the path — also
  disables persistence and keeps the run degraded, so nothing is first-placed
  raw. Rotating the salt means draining the node, stopping it, and deleting the
  state file and its `.enabled` and `.dirty` markers before the restart.
- **The set is bounded.** After 16 384 placements the oldest affinity is
  forgotten. A conversation that returns after that many newer affinities is
  first-placed, the same as a brand-new one.
- **First enable has a one-time gap.** Sessions already in flight when the state
  file is first created are not in it; that gap closes with the next restart.

The node-side guarantee is therefore: a raw prefix is not first-placed on a
second account after a node restart or a session-table eviction, provided the
affinity is among the newest 16 384. The owner-hub-key failover trade-off stays
fail-closed: a short conversation can be refused with `503`, and a longer one is
summarized once, even if the old hub is still a live peer. There is no
cross-account raw leak in that path.

The bounds remain: 64 serving hints and 256 moved/sent entries per session, 8192
sessions per hub, and 16 384 persisted seen affinities per node.

### Hub placement state

Set `hub_placement_state_file` to a persistent, writable path for each Hub.
The default is `hub-placement-state.jsonl` relative to the Hub's working
directory. Keep the file and its adjacent `.enabled` and `.head` files together
across restarts. Create the parent directory ahead of time and use a separate
path for each Hub process. The journal stores HMACs of conversation, route and
account identifiers. It contains no session IDs, API keys, request bodies or
summaries.

A Hub records potential exposure before sending inference or asking the
entry node to serve locally. It can reuse a verified route after a restart or
in-memory eviction. An account fingerprint exchanged in the authenticated
tunnel handshake binds the route to the credential, upstream address and path,
configured auth and extra headers, and the session salt. Changing those
settings invalidates that proof even when the account label or key is reused.
Owner changes, uncertain exposure and terminal peer requests leave evidence
that requires summarizing before the owner path can serve the conversation
again. If a summary is unavailable, the owner answers `503` before sending the
request to an upstream.

Upgrade the entry nodes before the Hubs. A current entry node can attest to a
fresh conversation, including a new child of a live parent. Without a record,
an upgraded Hub accepts raw first placement only with a fresh marker from a
current authenticated entry node and a valid owner and epoch. Treat existing
conversations first seen during the upgrade as unverified, including ones that
carry an old route hint. An older Hub can still serve traffic using its older
routing behavior. Mixed-version deployments have the journal's protection on
owner paths through upgraded Hubs. The journal is local evidence and is never
copied between Hubs. A new owner uses its own evidence and the entry node's
migration markers. Loopback inference goes directly to that Hub's account.
Clients may omit both session and conversation identifiers to use the entry
node's own account. These requests do not fail over on quota exhaustion.
Provide a stable session or conversation identifier for cross-account routing.

The journal keeps the latest 16 384 distinct conversations by insertion order.
An older returning conversation with no retained evidence still needs a summary
or a `503` unless the current entry can attest it is fresh. If both the entry and
the Hub have lost all evidence and the entry marks old work fresh, the Hub
cannot tell it apart from a new conversation.

Check `hubPlacement.healthy`, `hubPlacement.entries`, and
`hubPlacement.capacity` in `/status`. A damaged or missing journal after enable,
an invalid scope, or a failed write makes the journal unhealthy. Tunnel
inference that requires the journal receives a readable `503`. The Hub logs the
failure and keeps the files for diagnosis. The committed head validates all
journal bytes, including complete-record truncations and interrupted journal
updates. Use a matching, current copy for recovery. A coherent older backup of
both files can validate but omits later exposure evidence. If the current files
cannot be recovered, drain and stop the Hub, move all three files aside, and
restart with an empty journal. Existing conversations then follow the same
conservative rules as first enable. Summary caches remain in-memory and can be
rebuilt after restart.

## Two hubs

Two hubs can peer, each with its own public `forward_listen`, certificate and Go
key. Every node connects to both; each hub's pool is itself, all directly
connected nodes, and the peer hub's own key.

```text
laptop ──TLS──▶ hub A ──▶ upstream
   └────TLS──▶ hub B ──▶ upstream
node-c ──TLS──▶ hub A
   └────TLS──▶ hub B
hub A ◀──── hub link (TLS pin + per-pair token) ────▶ hub B
```

Node config:

```json
"hubs": [
  { "id": "hub-a", "addr": "a.example.com:9443", "token": "<laptop-A>", "fingerprint": "<hub A SHA-256>" },
  { "id": "hub-b", "addr": "b.example.com:9443", "token": "<laptop-B>", "fingerprint": "<hub B SHA-256>" }
]
```

Hub A config (`hub B` is symmetric):

```json
"peers": [
  { "id": "laptop", "kind": "node", "token": "<laptop-A>" },
  { "id": "node-c", "kind": "node", "token": "<node-c-A>" },
  { "id": "hub-b", "kind": "hub", "addr": "b.example.com:9443", "token": "<A-B>", "fingerprint": "<hub B SHA-256>" }
]
```

- `hubs` and the legacy single `hub` are mutually exclusive; `hub` is still read
  as a one-element list.
- `kind` defaults to `node`; `kind: hub` is only valid on a `role: hub`.
- Of each hub pair, the lexicographically smaller `id` dials and the larger one
  accepts. Only the dialer needs the peer's `addr` and `fingerprint`; the
  accepter can omit them. A missing `fingerprint` on the dialing side is
  rejected at startup.
- Each node-hub pair gets its own token; the A-B link gets another. Do not reuse
  `SHARED_SECRET`. `cluster_id` must be the same 32-byte hex value on every
  machine; a hello from another cluster is refused.
- `id` and `key_id` are globally unique. A reused `id`, `key_id`, token or
  `session_salt` is refused at startup (tokens/ids) or at hello (`key_id`,
  salt, cluster).
- The client edge (`listen`) stays on loopback. Only `forward_listen` is
  public; optionally require mTLS with `client_ca` and restrict the source IPs
  at the firewall. A dialer presents `client_cert`/`client_key` on its `hubs[]`
  entry or hub peer; both paths are required together. Certificates created by
  an older build have only the server-auth EKU and are rejected as client
  certificates: regenerate them (or issue a dedicated client certificate) for
  mTLS.
- `POST /admin/drain` on the loopback listener marks a hub as draining. New
  sessions get `503` with `Retry-After`; existing sessions and hub-peer egress
  continue. Set `admin_token` to require `X-Admin-Token` on all drain commands.
  `POST /admin/drain?off=1` clears either drain mode and reopens admissions.

Firewall:

- A ↔ B: `9443/tcp` (or the configured `forward_listen`), source restricted to
  the other hub's public address.
- laptop → A/B: `9443/tcp` from the laptop.
- node-c → A/B: `9443/tcp` through one reverse SSH tunnel per hub, landing on
  each hub's loopback.

### node-c's second tunnel

node-c has no public address. It already reaches hub A through a reverse SSH
tunnel; for hub B, add a second reverse tunnel that lands on B's loopback:

```sh
# on node-c
ssh -N -R 127.0.0.1:9444:b.example.com:9443 user@hub-b
```

Then point node-c's second `hubs` entry at `127.0.0.1:9444` (and the first at
the tunnel to A). The daemon does not create SSH tunnels; this is an ops step.
If the second tunnel is missing, B's pool simply lacks node-c and the laptop's
key is still shared.

### Rolling update and rollback

1. Upgrade the node binaries first (still on the old single-hub config). They
   then carry `Home`/`Served-By` when the hubs restart.
2. Upgrade hub A's binary, then hub B's, both still `role: node` or standalone
   hubs without the peer entry.
3. Switch B to `role: hub` with `forward_listen`, TLS and `cluster_id`; start it.
4. Add the `kind: hub` peer entries to A and B **only when both run the new
   build**. An old hub would route a hub egress a second time.
5. Restart B and A, then add B to laptop's `hubs`; after node-c's second tunnel
   exists, add B there too.
6. For each later update, check hub B is healthy, then drain A and wait for its
   in-flight requests as described below. Restart A only after it reports
   `ready`, then wait for its node and hub links and pool entry to return.
   Repeat for B, then update the nodes.

On a hub that supports waiting for in-flight requests, call
`POST /admin/drain?quiesce=1&timeout_seconds=30` on loopback. It immediately
stops admitting inference on the local listener and both kinds of tunnel. A
request refused before admission can be safely retried by its node or peer.
Already admitted responses, including streams, can finish using the current
process. The default timeout is 30 seconds and the allowed range is 1–600
seconds. Repeating the command preserves the original deadline.

Poll `GET /admin/drain` on the same listener, sending the configured admin
token when required. It reports `state`, `inFlight`, and the current
`deadline` if set. `quiescing` means requests are still in flight. `ready`
means no admitted requests remain and the hub is safe to restart.
`timed_out` means the deadline elapsed before the hub was ready. The hub
stays closed to new inference, and any unfinished streams continue. Keep
waiting for `inFlight` to reach zero, reopen admission with `POST
/admin/drain?off=1`, or explicitly choose to restart and cut off any remaining
requests. `accepting` is normal operation and `draining` means the older
session-steering mode is active.

For the first upgrade of a hub that only supports the older drain endpoint,
use `POST /admin/drain` and treat its restart as potentially interrupting
in-flight requests.

Rollback: remove B from each node's `hubs`; change B back to `role: node` with
`hub` pointing at A; remove the hub-peer entries from A and B; restart. A
session whose last account was B's key summarizes before moving (or returns
`503` when no summariser is configured); it never sends the original prefix.
Keep the previous binary next to the current one so a config rollback can be
followed by a binary rollback.

## Third node (node-c)

An intranet Ubuntu 20.04 host with no public address, reached through a reverse
SSH tunnel that lands on the hub's loopback:

```sh
# on node-c, keep it up with systemd or autossh
ssh -N -R 127.0.0.1:22022:127.0.0.1:22 zhangyz@101.200.36.237
```

The hub's key `~/.ssh/id_intranet` is authorised there with `from="127.0.0.1"`,
so it only works through that tunnel. From the hub: `ssh -p 22022 trinity@127.0.0.1`.

- binary: `/home/trinity/trinity/noded-linux-amd64`
- config: `/home/trinity/trinity/config.json` (`"id": "node-c"`)
- key: `/home/trinity/trinity/key.txt`, mode 600, owned by `trinity`
- service: user unit `trinity-node.service`; linger is on, so it survives logout
- listen: `127.0.0.1:18787` — 8787 is taken by RStudio Server on that host
- the client there points at `http://127.0.0.1:18787/v1`

The hub only needs a peer entry:

```json
{ "id": "node-c", "token": "<random>" }
```

Verified on 2026-12-07: `hub: node "node-c" connected`, `/status` ok, and a
relayed request through it returned 200 (`forwarded=true`).

## Outbound address family

Every outbound connection (upstream, usage, compaction, client identity and the
tunnel to a hub) uses the same dialer. `network.family` selects its policy:

```json
"network": { "family": "auto" }
```

- `auto` (default) follows the system address order and retries over IPv4 when
  an attempt ends with `network is unreachable`, which is what a host without a
  usable IPv6 route returns.
- `ipv4` dials A records only; `ipv6` dials AAAA only.

A node on an IPv4-only network needs no configuration. Set `ipv4` to skip the
failed IPv6 attempt entirely.

## Local proxy

The HTTP clients here honour `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY` and
nothing else; the Windows system-proxy setting is ignored, so Clash's "system
proxy" switch alone does not affect a node. A TUN device is different: it
changes the routing table, so every outbound socket lands in it even though the
code never asks for a proxy. What happens next is up to Clash — in direct mode
the traffic leaves from the machine's own address; in rule or global mode it can
leave from a proxy node, which changes the egress address the upstream account
sees.
The tunnel to the hub is a plain TLS dial, so TUN is the only thing that can
route it.

If the accounts rely on a stable egress address, keep a DIRECT rule for
`upstream.example.com` and the hub's IP, or leave Clash in direct mode while the
router runs. Measured on the laptop: `upstream.example.com:443` and
`101.200.36.237:9443` both showed `DIRECT` in Clash's connection list.

## Security

- The key file is read from disk and never leaves the machine. Use `0600`.
- The tunnel is TLS, authenticated by a pinned certificate and a per-pair token.
  Optional mTLS (`client_ca`) adds a verified client certificate; the dialer
  supplies it with `client_cert`/`client_key`. The client edge stays on
  loopback; only the hub's `forward_listen` is public.
- A relayed request is identified by the authenticated tunnel, not by a
  client-supplied header. `X-Fluffle-Owner`/`Epoch`/`Home`/`Served-By`/`Hop`/
  `From` are stripped before anything goes upstream, and a client cannot forge
  them to steer routing.
- A relayed request is never relayed again from a node, and a hub-peer egress is
  terminal (`Hop: 1`, `Hop >= 2` refused): one hop, so two nodes or two hubs at
  their limits cannot loop.
- A moved request that cannot be summarized is refused with `503`; the original
  prefix never reaches a second account.

## Rotating the hub certificate

Delete `hub-cert.pem` and `hub-key.pem`, restart the hub, and put the new
fingerprint into every node. Old nodes stop connecting until updated, which is
the intended effect.
