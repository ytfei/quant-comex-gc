# 2026-12-28 Rithmic R|Protocol API WebSocket Demo 立项与实测进展

## 目标

分析 `RProtocolAPI/`（Reference Guide 0.49.0.0 + proto + samples），用 uv + Python
写一个 WebSocket demo，检测是否能从 Rithmic 获取行情数据。

## 已完成

- 通读 Reference Guide、关键 proto、官方 `SampleMD.py` / `SampleMD.js`。
- 在项目根目录创建 uv 项目（Python 3.12）：
  - 依赖：`protobuf==7.37.1`、`websockets==17.4`
  - `scripts/gen_protos.py`：用系统 `protoc`（35.0）从 `RProtocolAPI/` 编译 13 个
    行情 Demo 所需 proto 到 `src/rithmic_demo/proto_gen/`
  - `src/rithmic_demo/protocol.py`：模板 ID 常量、请求构造、响应解析
  - `src/rithmic_demo/client.py`：`list_systems()` 与 `probe_market_data()`
  - `src/rithmic_demo/cli.py`：`rithmic-demo systems` / `rithmic-demo market`
- 实测 `systems` 子命令通过：`wss://rituz00100.rithmic.com:443` TLS/WebSocket 正常，
  `RequestRithmicSystemInfo(16)` → `ResponseRithmicSystemInfo(17)`，`rp_code=0`，
  返回 1 个系统 `Rithmic Test`（`aggregated_quotes=True`）。
- 用本地 mock WebSocket 服务回归测试 `market` 全流程（登录、订阅、150/151 推送、
  心跳、退订/登出、close）通过。
- 方案文档：`docs/RProtocolAPI-分析与WebSocket-demo方案.md`。

## 关键决定

- 传输按标准 protobuf 二进制帧处理（文档中的 Big Endian 说明不影响官方生成代码用法）。
- TLS 校验使用官方 `RProtocolAPI/etc/rithmic_ssl_cert_auth_params`，不使用跳过校验。
- 不引入 `grpcio-tools`（wheel 较大且网络慢），改用本机已安装的 `protoc 35.0`；
  `protobuf` 运行时选 7.37.1 以满足生成代码 7.35.0 的最低版本检查。
- 行情 Demo 只连 Ticker Plant（`infra_type=TICKER_PLANT`），只读订阅
  `LAST_TRADE | BBO`，不涉及下单。

## 下一步

- 需要用户提供 Rithmic 账号（`RITHMIC_USER` / `RITHMIC_PASSWORD`，写入 `.env` 即可）
  以及要验证的交易所/合约代码（如 `COMEX` / 当前主力黄金 `GCG7`），然后执行：
  `uv run rithmic-demo market --system "Rithmic Test" --duration 15`
  并把结果回填到文档 3.2 节。
- 如登录成功但收不到行情，检查 `ResponseMarketDataUpdate.rp_code`、合约代码写法、
  账号行情权限与系统名（paper `Rithmic Test` vs live system）。
- 后续可扩展：`RequestFrontMonthContract(113)` 查主力合约、History Plant 历史
  K 线（200/202/204/206）、自动重连与多合约订阅。
