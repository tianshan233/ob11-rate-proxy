# ob11-rate-proxy

轻量、高可靠、零侵入的 **OneBot v11 反向 WebSocket 发消息防封节流代理**。

专为 **SnowLuma / NapCat / LLOneBot** 等 QQ 协议端与 **NoneBot2** 等下游机器人后端设计：无需修改机器人插件源码，也不怕插件自动更新覆盖，在协议端与后端之间透明加入「**自适应双档节流 + 三级业务优先级 + 跨群公平轮询 + 同群安全合批 + 僵尸二维码防泄漏**」。

---

## 为什么需要它？

多群高频机器人（如多门店自助服务、查询/播报机器人）在高峰期容易遇到以下风控与体验问题：
1. **同秒并发刷屏触发风控**：几十个群同一秒触发指令，后端并发调用 `send_group_msg` 瞬间全怼出去，极易触发腾讯频率风控或冻结。
2. **单群刷屏拖垮全盘**：单个活跃群连续触发多条通知，把其他群用户的二维码/关键交互堵死。
3. **简单排队引发「僵尸二维码」**：若排队超过 NoneBot2 默认 30 秒超时，后端拿不到 `message_id` 无法撤回二维码，代理若继续把过期消息发出去会导致二维码永久滞留群内。

`ob11-rate-proxy` 通过以下设计一次解决上述全部问题：

```
SnowLuma / NapCat (协议端)
        │  ws://ob11-rate-proxy:15555/onebot/v11/ws
        ▼
┌──────────────────────────────────────────────────────────┐
│                     ob11-rate-proxy                      │
│                                                          │
│  • 下行事件（收消息 / 心跳 / API回包）  ──► 0 延迟直通      │
│  • 非发消息 API（delete_msg / 查群等） ──► 0 延迟插队直通   │
│  • 发消息 API（send_*）                ──► 三级优先级队列   │
│      ├─ HIGH   (二维码 / 带图)   最先发，满队列可淘汰 LOW   │
│      ├─ NORMAL (报错 / 常规查询) 跨群 Round-Robin 公平轮询  │
│      └─ LOW    (成功回执 / 播报) 同群自动合批 + 临期提权    │
│  • 平峰/高峰滞回双档节流（如 2.0s ↔ 1.5s ± 0.3s 抖动）     │
│  • 双门槛防过期（22s TTL）+ 合成标准失败 echo (retcode 10004)│
└──────────────────────────────────────────────────────────┘
        │  ws://your-nonebot-server:5555/onebot/v11/ws
        ▼
  NoneBot2 / OneBot v11 后端
```

---

## 核心特性

- **零侵入 & 协议级透传**：白名单透传 `X-Self-ID`、`X-Client-Role`、`Authorization`、`User-Agent` 及 URL 路径/查询串；禁用 WS 压缩（`compression=None`）且解除 1 MB 帧限制（`max_size=None`），2.5MB+ Base64 二维码零卡顿。
- **业务先处理、仅发消息错峰**：入站消息 0 延迟送达后端立即处理业务；`delete_msg` 撤回等控制类 API 不进队列 0 延迟插队直通，不影响二维码自动撤回。
- **平峰 / 高峰自适应滞回双档节流**：
  - 平时首条消息 **0 延迟秒回**，后续消息按平峰档（默认 `2.0s ± 0.3s`）从容发出；
  - 队列深度达到 `burst_enter_queue`（默认 `4`）自动切高速档（默认 `1.5s ± 0.3s`）消化积压；
  - 回落至 `burst_exit_queue`（默认 `1`）自动复归平峰档（滞回设计防频繁抖动）。
- **三级优先级 + 跨群公平轮询 + 交替防饥饿**：
  - 同优先级内按群号/用户号 Round-Robin 轮询（同群严格 FIFO，跨群绝不队头阻塞）；
  - 满队列遇到 `HIGH` 消息时自动淘汰一条最新 `LOW` 腾位，并给被淘汰请求合成标准 OneBot v11 失败 `echo`；
  - 交替临期提权（Aging）：先抢救临期 `HIGH`，再最多交替放行 1 条临期 `NORMAL/LOW`，既防低优饿死又绝不让整批低优堵死高优二维码。
- **可选同群低优安全合批发送（Coalescing，默认关闭）**：
  - 默认 `coalesce.enabled=false`；仅建议对**明确不需要独立撤回**的纯结果播报通道显式开启（开启后同批多条消息共享一个真实 `message_id`，撤回该 ID 会撤回整批）；
  - 仅合并精确无后缀的 `send_group_msg` / `send_msg(group)` 且为 `LOW` 级纯文本/at/可解析 reply 消息，自动按 OneBot 规范还原字符串 CQ 转义，并将 `reply` 借助入站缓存无损转为 `@发送者`；
  - 仅认领本会话实际生成的内部合并 ID，绝不误吞外部合法 `echo`；绝不合并 `HIGH` 二维码、`NORMAL` 报错/前置提示、含图片/文件/CQ 码字符串、带 `_async`/`_rate_limited` 后缀或私聊消息。
- **高可用并发加固**：
  - 融合单次调用 `_timeout` 与通道 `max_age_s` 的绝对截止时间护栏（覆盖入队、出队、等下游写锁与写帧前最终核对，杜绝写锁背压导致过期消息发出）；
  - 双向独立异步写锁（杜绝并发写 WS 帧异常）；
  - 先验握手后切流的单活会话切换（候选连接被上游拒绝时绝不踢掉健康旧连接与待发队列；同时支持即时中断慢握手）；
  - 支持文本及 UTF-8 二进制 JSON 帧节流；URL 凭据/查询参数在日志与 `/healthz` 中自动脱敏；
  - 每条通道默认面向 OneBot v11 `Universal` 单连接角色（如需分离 `API` / `Event` 连接请分端口部署）。

---

## 快速开始（Docker 推荐）

### 1. 准备配置

```bash
git clone https://github.com/tianshan233/ob11-rate-proxy.git
cd ob11-rate-proxy
cp config.example.json config.json
chmod 644 config.json   # 容器以 nobody 非特权用户运行，需保证配置可读
```

编辑 `config.json`，将 `upstream_url` 改为你的 NoneBot2 反向 WebSocket 地址（支持配置多条完全独立的通道，每条通道有独立的限速器、优先级队列与合批缓存）。

### 2. 启动容器

```bash
# 海外/直连环境
docker compose up -d --build

# 中国内地网络可传入镜像与 PyPI 加速参数
docker build \
  --build-arg PYTHON_IMAGE=docker.1ms.run/library/python:3.11-slim \
  --build-arg PIP_INDEX_URL=https://mirrors.aliyun.com/pypi/simple/ \
  -t ob11-rate-proxy .
docker compose up -d
```

### 3. 接入协议端（以 SnowLuma 为例）

将 SnowLuma 容器接入同一个 Docker 私有网络 `ob11-proxy-net`（无需向公网暴露任何代理端口）：

```bash
docker network connect ob11-proxy-net snowluma
```

将 SnowLuma 的 `wsClients[].url` 改为：

```
ws://ob11-rate-proxy:15555/onebot/v11/ws
```

重启 SnowLuma 服务（无需重启 QQ 客户端）即可无痛生效。

### 4. 查看实时状态（`/healthz`）

```bash
curl -s http://127.0.0.1:15555/healthz | python3 -m json.tool
```

返回示例包含每条通道的在线状态、当前档位（`normal`/`burst`）、当前生效间隔、各优先级队列深度、各优先级发送计数、合批次数与节省发送次数、过载/淘汰/过期/断连丢弃统计。

---

## 本地直接运行 & 自动化测试

环境要求：Python 3.11+，`websockets>=15,<18`。

```bash
pip install "websockets>=15,<18"

# 运行全部 15 项单元测试与异步并发集成压测
python -m unittest discover -s . -p "test_*.py" -v

# 本地直接启动
python proxy.py ./config.json
```

---

## 关键配置项说明

| 字段 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `base_interval_s` | `2.0` | 平峰档最小发消息间隔（秒） |
| `burst_interval_s` | `null` | 高峰档最小发消息间隔（秒，如 `1.5`）；不填或 `null` 表示固定单档 |
| `burst_enter_queue` / `burst_exit_queue` | `4` / `1` | 切入高峰档 / 复归平峰档的滞回队列深度阈值 |
| `jitter_s` | `0.3` | 随机抖动幅度（`±jitter_s`），使发送节奏更自然 |
| `max_queue_size` | `12` | 单通道最大排队消息数 |
| `max_est_wait_s` / `max_age_s` | `20.0` / `22.0` | 入队最大预估等待 / 出队最大存活时间（严守 NoneBot 30s 超时红线） |
| `priority.enabled` | `true` | 是否启用三级优先级调度 |
| `priority.high_if_has_image` | `true` | 含图片消息是否自动归入 `HIGH`（保护二维码优先发出） |
| `priority.aging_promote_s` | `12.0` | 防饥饿临期提权等待阈值（秒） |
| `coalesce.enabled` | `false` | 是否启用同群 `LOW` 消息合批（开启后同批共享单条真实 `message_id`，需独立撤回的通道请保持 `false`） |
| `coalesce.max_merge_count` / `max_merge_chars` | `4` / `1500` | 单次合批最大条数 / 最大字符数 |
| `downstream_ping_interval_s` | `20.0` | 下游 WS Ping 保活间隔（若某些旧协议端不响应 Ping 可设为 `null`） |

---

## 安全建议

- 代理端口默认仅在 `docker-compose.yml` 中绑定 `127.0.0.1`（供宿主机健康检查），协议端容器请通过 `ob11-proxy-net` 私有网络直连，**切勿将代理端口暴露到公网**。
- 若上游 NoneBot2 暴露在公网，请务必配置强 `ONEBOT_ACCESS_TOKEN` 并优先通过 `wss://` 或私有加密隧道连接。
- 本项目仅提供协议层流量整形与队列保护能力，请遵守目标平台相关使用规范，合理控制消息频率。

## License

[MIT](./LICENSE)
