# Trinitydeepseek1017

A three-node router for OpenCode Go. Every request leaves from the machine that
owns the key it uses, so no account sees traffic from another account's IP.

```
laptop ──TLS──▶ hub (cloud) ──▶ opencode.ai
node-c ──TLS──▶ hub
```

## How it behaves

| Moment | What happens |
|---|---|
| Normal | the local node sends with its own key |
| Local allowance under `spill_below` | the request goes to the hub |
| Hub has room | the hub sends with its own key |
| Hub is full | the hub tries its peers in order |
| Nobody has room | `429`, passed straight through |
| Session already spilled | it stays spilled until a cold point |

A spilled session comes home only when its context collapses (a compaction) and
the local key has recovered past 50%. Moving it earlier would throw away the
prompt cache on the node that is serving it.

A relayed request is never relayed again. Two nodes hitting their limits at the
same moment cannot bounce a request back and forth.

## What it does not do

- It does not retry `429`, cool nodes down, or reorder traffic by request rate.
  The client retries.
- It does not run a registry or score nodes. Three fixed peers in priority order
  is the whole routing table.
- It never sends a key anywhere. Each node reads its own from disk.

## Layout

```
cmd/noded/        the daemon; --config selects hub or node by its role
cmd/probe/        M0 traffic probe, kept for diagnosing the upstream
internal/edge/    OpenAI-compatible entry, key injection, session rewrite
internal/meter/   allowance parsing and the three windows
internal/usage/   /v1/usage client
internal/tunnel/  yamux link, HTTP over streams
internal/relay/   hub routing and the node-side spiller
internal/tlsutil/ self-signed certificate and fingerprint pinning
```

## Run

See [DEPLOY.md](DEPLOY.md). In short:

```sh
go build -o bin/noded ./cmd/noded
./bin/noded -config config.json
curl http://127.0.0.1:8787/status
```

## Test

```sh
go test ./...
```
