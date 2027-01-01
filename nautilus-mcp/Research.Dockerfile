# Build with a private wheelhouse as the entire build context.
FROM python:3.14-slim
ARG ANALYTICS=0
ENV POLARS_MAX_THREADS=2 OMP_NUM_THREADS=1
RUN --mount=type=bind,target=/wheels,readonly \
    extras="" && if [ "$ANALYTICS" = 1 ]; then extras="polars scipy duckdb"; fi && \
    python -m pip install --no-cache-dir --no-index --only-binary=:all: \
    --find-links=/wheels nautilus-trader pydantic pandas pyarrow $extras && \
    test -x /usr/bin/timeout && \
    python -c "from nautilus_trader.backtest import BacktestEngine, BacktestNode"
USER 65534:65534
