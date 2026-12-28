# Handoff: add the `lizzrabbit` provider

You are configuring an OpenAI-compatible client on a machine so it can use a
self-hosted router in front of its upstream. OpenCode is one example; the steps
below use it because that is the client on this machine. Read this whole file
before changing anything.

## What this adds

| | |
| --- | --- |
| Provider ID | `lizzrabbit` |
| Model IDs | `lizzrabbit/deepseek-v4.1-flash`, `lizzrabbit/deepseek-v4.1-flash-opendesign`, `lizzrabbit/deepseek-v4.1-flash-opencode` |
| Upstream model | `deepseek-v4.1-flash` (sent as the `model` field) |
| Official build | DeepSeek V4.1 Flash **1017** (`deepseek-v4.1-flash-1017`) |
| Endpoint | `http://127.0.0.1:8787/v1` (OpenAI-compatible) |
| Auth | none required; `apiKey: "router"` is a placeholder the proxy replaces |

The model parameters match the upstream entry: 1,000,000 context, 384,000
output, tools, reasoning effort `low|high|max`, text and image input, and the
same prices. Reasoning is read from `reasoning_content`. All three model ids
share those parameters; only the routing strategy differs.

## Model ids and routing

| Model ID | Routing strategy |
| --- | --- |
| `deepseek-v4.1-flash` | Default. Unchanged: a node keeps its configured provider order, and a hub places a new session with the Beijing-time OpenDesign share — 95% OpenDesign during `[09:00, 11:00)` and `[14:00, 18:00)`, 50% otherwise, with the remaining share going to the pace-weighted pool. |
| `deepseek-v4.1-flash-opendesign` | OpenDesign priority at any hour: whenever a usable OpenDesign account exists, the hub (or the node serving locally) prefers it, ignoring the Beijing share. |
| `deepseek-v4.1-flash-opencode` | OpenCode Go priority at any hour: whenever a usable OpenCode Go account exists, placement prefers it, ignoring the Beijing share. |

When the preferred family has no usable account, both explicit strategies fall
back to the remaining usable accounts by the original pace weights. A warm
session stays on its current account; the model id only chooses the strategy at
the next placement decision. With no usable account at all, the router keeps its
readable `503`.

The upstream always receives the base model `deepseek-v4.1-flash`: the
`-opendesign` and `-opencode` suffixes are normalized away on every outbound
request. A provider that sets its own `model` keeps that exact value instead.

Rollout: prepare the client file here, then merge the real local
`~/.config/opencode/opencode.json` and restart OpenCode, and roll the
nodes/hubs, only after the change's pull request is merged. Nothing in this
folder changes a running deployment by itself.

## Before you start

The endpoint only exists if a router process is running on the same machine:
`fluffled` in a new install, or the pre-rename `noded` on the standing
deployment. Check it:

```bash
curl -s -m 5 http://127.0.0.1:8787/healthz
```

- `ok` -> continue.
- Connection refused -> **stop**. Start the router first, or ask the person for
  the correct `baseURL` (it may not be `127.0.0.1`). Do not add the provider
  until the endpoint answers.

## Steps

1. Back up the configuration. The file is
   `~/.config/opencode/opencode.json` (Windows:
   `%USERPROFILE%\.config\opencode\opencode.json`).

   ```bash
   cp ~/.config/opencode/opencode.json ~/.config/opencode/opencode.json.bak
   ```

2. Merge `lizzrabbit.providers.json` from this folder into that file:
   - If `providers` already exists, add the `lizzrabbit` key to it.
   - If it does not, add the whole `providers` object.
   - Do not remove or rewrite any existing provider, MCP server, plugin or
     setting.

3. Confirm the file is still valid JSON:

   ```bash
   node -e "require('$HOME/.config/opencode/opencode.json'); console.log('ok')"
   ```

   Windows:

   ```powershell
   node -e "require(process.env.USERPROFILE + '/.config/opencode/opencode.json'); console.log('ok')"
   ```

   If this fails, restore the backup and stop.

4. Prove the endpoint actually answers before touching the default model:

   ```bash
   curl -sS -m 60 http://127.0.0.1:8787/v1/chat/completions \
     -H 'Content-Type: application/json' \
     -H 'X-Session-Id: handoff-check' \
     -d '{"model":"deepseek-v4.1-flash","messages":[{"role":"user","content":"say ok"}],"max_tokens":8,"stream":false}'
   ```

   You want HTTP 200 and a JSON body with `choices`. If you get a connection
   error, a 404, or a 5xx, go to **Rollback**.

5. Only after step 4 succeeds, restart OpenCode and select the model:

   ```text
   /models
   # choose "LizzRabbit" then one of:
   #   "DeepSeek V4.1 Flash 1017"                  (default time-share)
   #   "DeepSeek V4.1 Flash 1017 (OpenDesign priority)"
   #   "DeepSeek V4.1 Flash 1017 (OpenCode Go priority)"
   ```

   Optionally set it as the default by adding to `opencode.json`:

   ```json
   "model": "lizzrabbit/deepseek-v4.1-flash"
   ```

   Do not set the default until step 4 passed.

## Rollback - do this the moment anything fails

The previous setup must keep working. Roll back if the endpoint check fails, if
the model does not appear in `/models`, or if the first request errors.

1. Restore the backup:

   ```bash
   cp ~/.config/opencode/opencode.json.bak ~/.config/opencode/opencode.json
   ```

2. If you already changed the default model, remove the `"model"` line, or set
   it back to the previous value you recorded in step 0. Write that value down
   **before** editing.

3. Restart OpenCode and confirm the previous model answers with a one-line
   prompt.

4. Report: what failed, the exact error text, and that you rolled back. Do not
   try to "fix" the router or the provider definition by guessing.

## Rules

- Never delete the `.bak` file; it is the rollback.
- Never change more than the `providers` entry and the optional `model` key.
- Never paste the API key or the router's credentials into a repository.
- If the endpoint is not on this machine, `127.0.0.1` is wrong: ask for the
  address instead of experimenting.
