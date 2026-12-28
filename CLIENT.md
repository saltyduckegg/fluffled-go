# 接入说明书：让 OpenAI 兼容客户端走本机 Fluffle 节点（以 OpenCode 为例）

这份文档给"要在某台机器上把客户端指到 Fluffle 节点"的 AI 或人看。
一句话：**客户端不再直连上游，而是连本机 127.0.0.1 上的 fluffled（老部署里进程名仍是 noded）；真实 key 只在节点进程里，客户端用占位符。** 任何说 OpenAI chat API 的客户端都可以用，下面以 OpenCode 为例。

---

## 1. 先确认节点在跑

每台机器一个节点，监听本机回环。端口不统一，先看这台机器是哪个：

| 机器 | 地址 |
|---|---|
| 笔记本 laptop | `http://127.0.0.1:8787/v1` |
| 内网 node-c | `http://127.0.0.1:18787/v1` |

检查：

```bash
curl -s http://127.0.0.1:<端口>/healthz          # 期望 ok
curl -s http://127.0.0.1:<端口>/status           # 期望 ok:true 和三个窗口的百分比
```

`/status` 里 `windows.monthly.percent` 是这个账号本月用了多少，`headroom` 是最紧的那个窗口的剩余。
`headroom` 低于 `spill_below`（默认 0.15）时，这个节点会把请求溢出给别的节点，客户端无感。

如果连不上，先查服务：

```bash
# 内网 node-c（用户级 systemd）
systemctl --user status trinity-node
systemctl --user restart trinity-node

# 笔记本（计划任务）
schtasks /Query /TN TrinityNode
```

部署细节在 `DEPLOY.md`，这里不重复。

---

## 2. 改客户端配置（以 OpenCode 为例）

配置文件：

- Linux / macOS：`~/.config/opencode/opencode.json`
- Windows：`%USERPROFILE%\.config\opencode\opencode.json`

在 `providers` 里加一个 provider（已有的话就改 `baseURL` 和 `apiKey`）：

```json
{
  "providers": {
    "fluffle": {
      "name": "Fluffle Router",
      "package": "@opencode/ai/providers/openai-compatible",
      "settings": {
        "baseURL": "http://127.0.0.1:18787/v1",
        "apiKey": "router"
      },
      "models": {
        "deepseek-v4.1-flash": {
          "name": "DeepSeek V4.1 Flash",
          "capabilities": {
            "tools": true,
            "input": ["text", "image"],
            "output": ["text"],
            "reasoning": { "supported": true, "effort": ["low", "high", "max"] }
          },
          "compatibility": {
            "reasoningField": "reasoning_content",
            "maxTokensField": "max_tokens"
          },
          "limit": { "context": 1000000, "output": 384000 },
          "cost": { "input": 0.15, "output": 0.6, "cache_read": 0.003 }
        },
        "deepseek-v4.1-flash-opendesign": {
          "name": "DeepSeek V4.1 Flash (OpenDesign priority)",
          "capabilities": {
            "tools": true,
            "input": ["text", "image"],
            "output": ["text"],
            "reasoning": { "supported": true, "effort": ["low", "high", "max"] }
          },
          "compatibility": {
            "reasoningField": "reasoning_content",
            "maxTokensField": "max_tokens"
          },
          "limit": { "context": 1000000, "output": 384000 },
          "cost": { "input": 0.15, "output": 0.6, "cache_read": 0.003 }
        },
        "deepseek-v4.1-flash-opencode": {
          "name": "DeepSeek V4.1 Flash (OpenCode Go priority)",
          "capabilities": {
            "tools": true,
            "input": ["text", "image"],
            "output": ["text"],
            "reasoning": { "supported": true, "effort": ["low", "high", "max"] }
          },
          "compatibility": {
            "reasoningField": "reasoning_content",
            "maxTokensField": "max_tokens"
          },
          "limit": { "context": 1000000, "output": 384000 },
          "cost": { "input": 0.15, "output": 0.6, "cache_read": 0.003 }
        }
      }
    }
  }
}
```

要点，别改错：

- `baseURL` 末尾要有 `/v1`，端口按上面那张表换成这台机器的。
- `apiKey` 是**占位符**，随便写；节点会用自己磁盘上的 key 覆盖 `Authorization`。
- 三个模型 id 都要和路由器认的完全一致，它们决定路由策略：
  - `deepseek-v4.1-flash`：默认。节点按 `providers[]` 顺序选；hub 新会话按北京时间给 OpenDesign 份额（`[09:00,11:00)`、`[14:00,18:00)` 默认 95%，其余 50%）。
  - `deepseek-v4.1-flash-opendesign`：忽略时间段，只要有可用的 OpenDesign 账号就优先放过去。
  - `deepseek-v4.1-flash-opencode`：忽略时间段，只要有可用的 OpenCode Go 账号就优先放过去。
  - 首选的一类都不可用时，回退到剩余可用账号按原有 pace 权重选择；全部不可用仍是可读的 503。会话已粘住时不会因为换模型 id 而迁移。
  - 上游收到的 `model` 永远是基础 `deepseek-v4.1-flash`：`-opendesign` / `-opencode` 后缀会在出站请求里被归一化掉；provider 自己配置了 `model` 则原样使用它。
- `capabilities` / `compatibility` / `limit` 照抄。`reasoning_content` 和 `max_tokens` 这两个兼容字段不对，推理内容会丢或者请求被拒。
- 不需要自己加任何会话头；客户端会带，头名必须和节点 `provider.session_header` 一致。
- `providers` 下的 `"fluffle"` 只是本地标签；已经用 `"trinity"` 的配置不用改，改名不影响请求。
- 真正合并本机 `~/.config/opencode/opencode.json` 并重启客户端、以及滚动更新节点/hub，是在这次改动的 PR 合并**之后**才做的部署步骤；改配置前先备份，改完按第 3 节验证。

---

## 3. 重启并验证

改完重启客户端（OpenCode 为例：桌面版整个退出再开，或者重启它的后台服务）。

最直接的验证是在这台机器上发一条请求：

```bash
curl -s http://127.0.0.1:18787/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'X-Session-Id: ses_setup_check' \
  -d '{"model":"deepseek-v4.1-flash","messages":[{"role":"user","content":"Reply with: ok"}],"max_tokens":10,"stream":false}'
```

期望：`200`，`usage.prompt_tokens` 是一个小数字，`choices[0].message.content` 有内容。

客户端里再发一条消息，确认有回复、工具调用正常、思考内容显示正常。

---

## 4. 它会怎么表现（给用户解释用）

- **key 不出机器**：每个节点的 key 只在它自己磁盘上，客户端永远拿不到。
- **新会话放哪**：按"到期压力"选——本月额度剩得多、离重置近的节点优先。会话一旦定下来就粘住。用 `deepseek-v4.1-flash-opendesign` / `deepseek-v4.1-flash-opencode` 时，新会话/重放会忽略时间段，优先放到可用的 OpenDesign / OpenCode Go 账号；首选类不可用就回退到其余可用账号。放行结果（`rule`、`branch`、选中账号）会出现在 hub 日志和 `/status.placement`。
- **换账号时才压缩**：路由因为额度把会话挪到另一个账号时，才用配置的 summariser 把老对话压成摘要；手动切模型、首次到达都保持完整上下文。压过之后这个会话会一直用那份摘要。手动换模型 id 只影响下一次放置决策，不会把已粘住的会话搬走。
- **429 / 400**：短时并发限制（`rate_limit_error`）只让该 provider 短暂冷却，并自动用同一请求重试下一个可用 provider（只有它是最后一个/唯一 provider 时才把上游 429 原样返回），不会进入长时间封禁；额度/窗口耗尽类的 429 或 400（例如 `model_window_limit`）才会进入长时间封禁并切换账号。
- **上游看到的客户端身份**：节点会把 `User-Agent` 和 `X-Opencode-Client` 改成这台机器自己的 OpenCode 身份（格式 `opencode/<build>/<version>/<client>`），不会带上原始客户端的版本。节点没装 OpenCode 时，默认用 GitHub 稳定版往前 2 个版本；离线才用固定的 `fallback_version`。不需要在客户端配置。

---

## 5. 排错

| 现象 | 原因 | 处理 |
|---|---|---|
| `connection refused` | 节点没跑 | `systemctl --user status trinity-node` / `schtasks /Query /TN TrinityNode` |
| `401` / `403` | 节点上的 key 无效或过期 | 换 `/home/trinity/trinity/key.txt` 或对应机器的 key 文件，重启节点 |
| `404 model not found` | 模型 id 不对 | 用 `deepseek-v4.1-flash`、`deepseek-v4.1-flash-opendesign` 或 `deepseek-v4.1-flash-opencode` |
| `429 rate_limit_error` | 短时并发限制 | 等几秒重试，别换节点 |
| 首轮很慢（3~5 秒） | 刚好触发额度迁移后的摘要压缩 | 正常，同一会话后续请求是毫秒级 |
| 一直 `forwarded` 到别的节点 | 本机 headroom 低于阈值 | 正常行为；想看细节看节点日志 |
| 端口被占用 | 该机器上已有服务占用 | 换一个空闲端口，改 config 的 `listen` 和客户端 `baseURL` |

`trinity-node` / `TrinityNode` 是现存部署的服务名，暂时保留；改名时和 unit / 计划任务一起改。

---

## 6. 一句话给 AI

> 把 `~/.config/opencode/opencode.json` 里 provider 的 `baseURL` 指向本机节点的 `/v1`，`apiKey` 随意，模型 id 用 `deepseek-v4.1-flash`（或 `deepseek-v4.1-flash-opendesign` / `deepseek-v4.1-flash-opencode` 选择优先级）并带上 `reasoning_content` / `max_tokens` 兼容字段，然后重启客户端，用一条 chat/completions 确认 200。

## Two hubs

A node may be configured with `hubs: [hub-a, hub-b]`. The client still points at
that node's local `listen`; owner selection, failover and compaction happen
inside the node and the hubs. If the node itself is unavailable, point the
client at another node; a client that switches nodes has no session hint, so the
new node may treat an existing session as new.
