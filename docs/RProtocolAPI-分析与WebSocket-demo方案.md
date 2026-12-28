# R|Protocol API 文档分析与 WebSocket Demo 方案

> 目标：基于账号开通后下载的 `RProtocolAPI/` 包（`Reference Guide` 0.49.0.0 +
> proto + samples），验证能否通过 WebSocket 登录 Rithmic Ticker Plant 并拿到
> 实时行情（LastTrade / BestBidOffer）。
>
> Demo：`uv` + Python 3.12，代码在 `src/rithmic_demo/`。

## 1. 协议分析（Reference Guide 要点）

### 1.1 传输与编码

| 项目 | 结论 |
| --- | --- |
| 传输 | WebSocket over TLS：`wss://<host>:443`，官方示例地址 `wss://rituz00100.rithmic.com:443` |
| 帧类型 | 二进制帧，一帧 = 一条序列化后的 **Google Protocol Buffers** 消息（`SerializeToString()` / `ParseFromString()`） |
| 路由 | 每条消息必有 `template_id`（field number `154467`，`int32`），先用 `base.proto` 的 `Base` 解出 `template_id`，再选对应消息类解析 |
| 分包 | 一条 WebSocket 二进制帧就是一条完整 protobuf 消息；响应序列的结束由 `rp_code` / `rq_hndlr_rp_code` 判定（见 1.4） |
| TLS | 官方 `etc/rithmic_ssl_cert_auth_params` 是 USERTrust RSA 根证书（CA bundle），Python `ssl.create_default_context()` + `load_verify_locations()` 即可；服务端证书为 `*.rithmic.com`（Sectigo 链到 USERTrust） |
| 字节序 | 文档写“Server uses Big Endian”，但官方 Python/JS 示例都直接用标准 protobuf 运行时收发，没有额外字节交换；按标准 protobuf 处理即可 |
| 心跳 | 登录响应带 `heartbeat_interval`；空闲时必须周期性发 `RequestHeartbeat`(18)，服务端回 `ResponseHeartbeat`(19)；有持续更新时可免发 |

### 1.2 基础设施（Plant）与模板分组

Rithmic 按功能分成 5 类 Plant，**每类 Plant 用独立 WebSocket 连接并单独登录**
（登录请求里用 `infra_type` 区分）：

| Plant | `RequestLogin.SysInfraType` | 用途 | 模板 ID 范围（节选） |
| --- | --- | --- | --- |
| Ticker Plant | `1` | 实时行情订阅与推送 | 100–163（LastTrade 150、BBO 151、Depth 160…） |
| Order Plant | `2` | 下单、账户、订单/成交回报 | 300–358（LoginInfo 300、NewOrder 312…） |
| History Plant | `3` | 历史 K 线 / Tick / Volume Profile | 200–251（TimeBar 200/202/250、TickBar 204/206/251） |
| PnL Plant | `4` | 持仓盈亏 | 400–451 |
| Repository Plant | `5` | 协议/条款文档 | 500–507 |

公共模板（各 Plant 通用）：Login 10/11、Logout 12/13、Reference Data 14/15、
System Info 16/17、Heartbeat 18/19、Gateway Info 20/21、Flow Control 22/23、
Session Config 24/25、Reject 75、User Account Update 76、Forced Logout 77。

### 1.3 行情 Demo 的最小调用链

```
Client                                          Server (Ticker Plant)
  |-- WebSocket TLS connect wss://rituz00100...:443 -->|
  |-- RequestRithmicSystemInfo (16) ------------------>|
  |<-- ResponseRithmicSystemInfo (17) ------------------|  system_name[] / has_aggregated_quotes[]
  |                     （取到 system_name 后，通常由服务端断开这条连接）
  |== 新建连接（同一个 URI） ==|
  |-- RequestLogin (10, infra_type=TICKER_PLANT) ----->|  user/password/system_name/app_name/app_version/template_version
  |<-- ResponseLogin (11) -----------------------------|  rp_code=["0"] 成功；heartbeat_interval
  |-- RequestMarketDataUpdate (100, SUBSCRIBE) ------->|  symbol/exchange/update_bits
  |<-- ResponseMarketDataUpdate (101) -----------------|  rp_code=["0"] 订阅成功
  |<-- LastTrade (150) / BestBidOffer (151) ... <------|  订阅后的快照 + 增量推送
  |-- RequestHeartbeat (18) -------------------------->|  按 heartbeat_interval 空闲发送
  |<-- ResponseHeartbeat (19) -------------------------|
  |-- RequestMarketDataUpdate (100, UNSUBSCRIBE) ----->|
  |-- RequestLogout (12) ----------------------------->|
  |<-- ResponseLogout (13) ----------------------------|
  |-- WebSocket close(1000) -------------------------->|
```

关键字段：

- `RequestLogin`(10)：`template_id=10`、`template_version="5.55"`（官方 SampleMD 的值，需与 proto 包匹配）、`user`、`password`（明文，依赖 TLS 保护）、`app_name`、`app_version`、`system_name`（来自 17 响应）、`infra_type=TICKER_PLANT(1)`；可选 `aggregated_quotes`。
- `ResponseLogin`(11)：`rp_code` 长度 1 且值为 `"0"` 才算成功；否则长度为 2（错误码 + 错误文本）。成功时关注 `heartbeat_interval`（秒）。
- `RequestMarketDataUpdate`(100)：`symbol`、`exchange`、`request=SUBSCRIBE(1)/UNSUBSCRIBE(2)`、`update_bits`（位掩码：`LAST_TRADE=1`、`BBO=2`、`ORDER_BOOK=4`、`OPEN=8` … 可按需组合）。
- `LastTrade`(150)：`presence_bits` 标记当前消息含哪些字段（`LAST_TRADE=1, NET_CHANGE=2, PERCENT_CHANGE=4, VOLUME=8, VWAP=16`），`trade_price`、`trade_size_64`（旧 `trade_size` 已废弃）、`volume`、`aggressor`（1=BUY, 2=SELL）、`is_snapshot`（首包快照）、`ssboe`/`usecs`（交易所时间）。
- `BestBidOffer`(151)：`presence_bits`（`BID=1, ASK=2, LEAN_PRICE=4`），`bid_price`/`ask_price`、`bid_size_64`/`ask_size_64`、`bid_orders`/`ask_orders`、`is_snapshot`、`ssboe`/`usecs`。

### 1.4 响应结束判定与错误处理

- 判断成功：`rp_code == ["0"]`；失败：`rp_code` 有 2 项（错误码 + 错误文本）。
- 多包响应：若出现 `rq_handler_rp_code`（proto 字段名 `rq_hndlr_rp_code`）表示**还有后续响应**；出现 `rp_code` 表示**本条请求的响应结束**。
- 推送类消息（150/151）与请求响应（101/19）会交错到达，消费循环必须按 `template_id` 分发，不能假设“发一个请求→下一条一定是它的响应”。

### 1.5 扩展模板（本次 Demo 未使用）

- 历史行情（History Plant，`infra_type=HISTORY_PLANT`）：`RequestTimeBarUpdate` 200 / 响应 201 / `TimeBar` 250、`RequestTimeBarReplay` 202 / 203、`RequestTickBarUpdate` 204 / 205、`RequestTickBarReplay` 206 / 207。指南第 4 节提醒：大时间段可能被截断，可平移时间窗口补拉。
- 深度/盘口：`RequestDepthByOrderSnapshot` 115 / 116、`DepthByOrderUpdates` 117 / 118、`DepthByOrder` 160。
- 合约发现：`RequestFrontMonthContract` 113/114、`RequestSearchSymbols` 109/110、`RequestProductCodes` 111/112。
- 下单与账户：Order Plant 模板 300+；本 Demo 只做只读行情探测，不涉及交易。

## 2. Demo 设计

### 2.1 技术选型

| 项 | 选择 | 说明 |
| --- | --- | --- |
| 环境 | `uv` + Python 3.12 | `pyproject.toml` 声明依赖，`uv sync` 创建 `.venv` |
| WebSocket | `websockets>=15` | `websockets.asyncio.client.connect`，TLS 走 `ssl.SSLContext` |
| Protobuf | `protobuf==7.37.1`（运行时）+ 系统 `protoc` 35.0 | `scripts/gen_protos.py` 从 `RProtocolAPI/` 编译所需 `.proto` 到 `src/rithmic_demo/proto_gen/`，生成代码要求运行时 ≥ 7.35.0 |
| TLS | `RProtocolAPI/etc/rithmic_ssl_cert_auth_params` | 可用 `--cafile`/`RITHMIC_CAFILE` 覆盖，`--insecure` 仅调试 |

### 2.2 代码结构

```
quant-comex-gc/
├── pyproject.toml / uv.lock / .env.example / .gitignore
├── docs/RProtocolAPI-分析与WebSocket-demo方案.md   # 本文档
├── notes/2026-12-28-*.md                          # 实施进展与实测记录
├── scripts/gen_protos.py                          # proto → _pb2.py
├── src/rithmic_demo/
│   ├── protocol.py        # 模板 ID 常量 + 请求构造 + 响应解析
│   ├── client.py          # list_systems() / probe_market_data() 异步实现
│   ├── cli.py             # 子命令 systems / market，.env 与参数读取
│   └── proto_gen/         # 生成的 protobuf 模块（由脚本生成）
└── RProtocolAPI/          # 官方原始包（proto/doc/samples/etc）
```

### 2.3 探测流程（两个阶段）

1. **`systems`（无需账号密码）**：连接 `wss://rituz00100.rithmic.com:443` → 发
   `RequestRithmicSystemInfo(16)` → 收 `ResponseRithmicSystemInfo(17)`，打印
   `system_name[]` 与 `has_aggregated_quotes[]`。用于验证网络可达、TLS、WebSocket、
   protobuf 编解码和账号可用系统名。
2. **`market`（需要账号）**：新连接 → `RequestLogin`(TICKER_PLANT) → `RequestMarketDataUpdate`
   SUBSCRIBE（`LAST_TRADE | BBO`）→ 在 `--duration` 秒内消费并打印消息 → 统计
   LastTrade / BBO 数量 → 发送 UNSUBSCRIBE、Logout、close(1000) 优雅退出。

判定：

- 进程退出码 0 且 summary 为 `PASS`：登录+订阅成功且窗口内收到至少一条
  `LastTrade` 或 `BestBidOffer`。
- 登录失败/超时/无数据：退出码 1，并打印 `rp_code` 或失败原因。

### 2.4 使用方式

```bash
uv sync
uv run python scripts/gen_protos.py

# 1) 只测连通性与系统列表
uv run rithmic-demo systems

# 2) 通过环境变量或 .env 提供账号
cp .env.example .env   # 填 RITHMIC_SYSTEM / RITHMIC_USER / RITHMIC_PASSWORD / RITHMIC_EXCHANGE / RITHMIC_SYMBOL/URL
uv run rithmic-demo market --duration 15

# 也可以显式传参
uv run rithmic-demo market \
  --uri wss://rituz00100.rithmic.com:443 \
  --system "<system_name>" --user "<user>" --password "<password>" \
  --exchange COMEX --symbol GCG7 --duration 15
```

环境变量：`RITHMIC_URI`、`RITHMIC_SYSTEM`、`RITHMIC_USER`、`RITHMIC_PASSWORD`、
`RITHMIC_EXCHANGE`、`RITHMIC_SYMBOL`、`RITHMIC_CAFILE`。

## 3. 实测结果

### 3.1 连通性与系统列表

已执行 `uv run rithmic-demo systems --timeout 20`，结果 **PASS**：

```text
connecting to wss://rituz00100.rithmic.com:443 ...
connected (TLS handshake + WebSocket upgrade OK)
sent RequestRithmicSystemInfo (template_id=16)
rp_code=0 OK, 1 systems available

Available Rithmic systems
=========================
  Rithmic Test  aggregated_quotes=True
```

说明：`rituz00100.rithmic.com:443` 是测试网关，仅返回 `Rithmic Test` 一个系统；
TLS（官方 USERTrust CA bundle）、WebSocket 升级、protobuf 编解码与 16→17
请求响应链路均已验证通过。登录与订阅需要账号密码后继续实测（见 3.2）。

另外用本地 mock WebSocket 服务对 `market` 全流程（10→11 登录、100→101 订阅回执、
150/151 推送、18/19 心跳、100 UNSUBSCRIBE + 12→13 登出、close(1000)）做了回归测试，
逻辑通过。

### 3.2 登录与行情订阅

> 待填写：需要用户提供（或写入 `.env`）`RITHMIC_USER` / `RITHMIC_PASSWORD`，
> 以及要验证的 exchange/symbol；`RITHMIC_SYSTEM` 可先用 `Rithmic Test`。
> 执行 `uv run rithmic-demo market --system "Rithmic Test" --duration 15` 后，
> 将 system_name、exchange/symbol、LastTrade/BBO 条数和 PASS/FAIL 结果回填到本节。

## 4. 风险与后续

| 项 | 说明 |
| --- | --- |
| 账号权限 | 登录成功不代表有行情权限：`ResponseMarketDataUpdate` 的 `rp_code` 非 0 或一直无推送，通常是账户未订阅对应交易所行情、paper/live system 不匹配或 symbol 格式不对 |
| symbol 格式 | Rithmic 常用“品种代码 + 月份代码 + 年份”，如 COMEX 黄金 `GCG7`、CME 微型纳指 `MESH7` 等；具体写法取决于当前主力合约月份，应先用 `RequestFrontMonthContract`(113) 或 `RequestSearchSymbols`(109) 查询确认 |
| 多 Plant | 行情、历史 K 线、下单是不同连接/不同 `infra_type`，不能在同一连接里混用 100+ 与 200+ 模板 |
| 心跳 | 按登录响应的 `heartbeat_interval` 空闲发送；Demo 实现为每收到任意消息重置心跳计时，空闲超时即发 18 |
| 断线重连 | Demo 未做自动重连/会话恢复，生产化需加指数退避重连与重新订阅 |
| 安全 | `password` 在 protobuf 中明文传输，必须走 `wss://`；`.env` 已加入 `.gitignore`，不要提交凭据 |
| 协议版本 | 登录用 `template_version="5.55"` 来自官方 SampleMD；升级 `RProtocolAPI` 包后应重新生成 proto 并核对 Release.Notes |
