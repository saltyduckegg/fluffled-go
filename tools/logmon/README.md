# Live log and quota monitor

A small standalone Node.js dashboard that streams node/hub logs and shows each
node's provider quota snapshots (`/status.providers[].windows`) together with
the placement score (`pace`, `weight`, `share`, time-share window) from hub
placement decisions. It shows no host memory or process data.

## Run

```sh
node tools/logmon/server.mjs
```

Open http://127.0.0.1:47610/ in your browser. No packages or build step are
required (Node 20+ with global `fetch`).

## Configuration

All settings are optional and default to the deployment documented in
`DEPLOY.md`:

| Variable | Meaning |
|---|---|
| `LOGMON_PORT` | HTTP port (default 47610) |
| `LOGMON_NODE_LOG` | Path to the local node log file (default `<repo>/tmp/node-run.log`) |
| `LOGMON_SSH` | Path to the `ssh` executable |
| `LOGMON_SSH_KEY` | SSH key used to reach hubs (default `~/.ssh/trinity_ed25519`) |
| `LOGMON_STATUS_INTERVAL` | Provider status poll interval in ms (default 5000) |
| `LOGMON_ENDPOINTS` | JSON array of `/status` endpoints to poll |

Each endpoint in `LOGMON_ENDPOINTS` has `id`, `label`, `kind` (`local` or
`ssh`), and either `url` (local) or `host` + `cmd` (run over SSH). The default
set covers the laptop node, both hubs and node-c (when its reverse tunnel is
up).

## What is shown

- **5h / weekly / monthly limits**: `windows.rolling`, `windows.weekly`,
  `windows.monthly` percent and reset time (Beijing time) from the most recent
  `/status` probe of each provider. Providers without a usage endpoint show `—`.
- **Placement score**: the last `pace`, `weight`, `share` and (for the
  time-share rule) `peak`/`off-peak` window for that provider account, read from
  hub placement logs and `/status.placement`.
- **Logs**: live tails of the local node log, hub A `hub.log` and hub B journal,
  with keyword filtering and an errors-only toggle.

The monitor only reads logs and `/status`; it never changes routing or keys.
