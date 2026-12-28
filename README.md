# quant-comex-gc — Rithmic R|Protocol API WebSocket demo

Probe whether a Rithmic account can connect and receive COMEX/market data via
the `R | Protocol API` (protobuf over WebSocket).

- Protocol analysis: `docs/RProtocolAPI-分析与WebSocket-demo方案.md`
- Official package: `RProtocolAPI/` (proto definitions, Reference Guide, samples)
- Demo code: `src/rithmic_demo/` (uv + Python 3.12)

## Quick start

```bash
uv sync
uv run python scripts/gen_protos.py

# 1) connectivity + list systems (no credentials)
uv run rithmic-demo systems

# 2) login + subscribe + collect (credentials via env or .env)
cp .env.example .env   # edit credentials / system / exchange / symbol
uv run rithmic-demo market --duration 15
```

See the docs file for the protocol walkthrough and troubleshooting.
