# Build with a private wheelhouse as the entire build context.
FROM python:3.14-slim
RUN --mount=type=bind,target=/wheels,readonly \
    python -m pip install --no-cache-dir --no-index --only-binary=:all: \
    --find-links=/wheels nautilus-trader pydantic pandas pyarrow && \
    test -x /usr/bin/timeout && \
    python -c "from nautilus_trader.backtest import BacktestEngine, BacktestNode"
USER 65534:65534
