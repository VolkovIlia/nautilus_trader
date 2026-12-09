# Russian market integration (initial development)

Native Rust, using Nautilus network transport and model types. No OsEngine runtime,
Python broker SDK, subprocess, or external trading engine is required.

| Capability | Status |
|---|---|
| MOEX ISS board-specific intraday historical bars | Initial implementation |
| T-Bank REST instrument lists and intraday historical bars | Initial implementation |
| TradingNode DataClient factories / Python bindings | Not implemented |
| T-Bank gRPC market and private streams | Not implemented |
| Order execution, account reconciliation, sandbox admission | Not implemented |
| MOEX direct FIX/FAST/TWIME or Algopack | Not implemented |

Use explicit instrument IDs and dated instrument terms to construct BarMapping.
No assumption that MOEX ticker alone is unique. T-Bank volume is in lots and
must be converted to instrument units. ISS volume semantics depend on the market.
Prices are source quotation units; bonds and futures require instrument-specific
economic models, not naive equity cash arithmetic. This initial history API
supports minute/hour candles only, with UTC windows and receipt-time ts_init.
It does not establish point-in-time historical availability or replay completeness.

Sources:
- https://developer.tbank.ru/invest/intro/developer/protocols/
- https://developer.tbank.ru/invest/services/quotes/marketdata
- https://docshub.moex.com/docs/protocols/ISS/developer_guide/getting_started
- https://www.moex.com/a2920

Implementation is original, not a port of third-party C# source.
Run `cargo test -p nautilus-russian` and `cargo test -p nautilus-russian --no-default-features`.
Do not use for live trading.
