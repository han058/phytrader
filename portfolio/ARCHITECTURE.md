# Architecture and verification

## Offline path

```text
demo_candles -> normalize_ohlcv_time_grid -> TradingStrategy.decisions
              -> next traded open -> Position -> SignalVerifier -> print_results
```

[auto_runner.py](../auto_runner.py) retains scheduling and session-accounting functions. The public entry point replaces the private live loop with a deterministic replay. [strategy.py](../strategy.py) uses an example EMA direction, not a renamed production signal.

[backtest.py](../backtest.py) expects completed five-minute candles with a unique time index and an explicit boolean `warning` known at the open. Elapsed time advances through missing intervals but those intervals cannot generate or fill an order. A warning or unavailable status blocks buys only. A decision made after a close cannot fill at that close. The replay applies adverse slippage and fees on each side and measures adverse movement over the half-open interval from entry to exit. It does not model a queue, latency or order-book impact.

## Components outside the demo

- **Data.** [The rate limiter](../upbit_rate_limiter.py) shares request slots between processes. [Daily refresh](../daily_anchor_attention_scan.py) publishes progress per market and retries incomplete work. [The trade window](../socket_bot.py) aggregates aggressive buy and sell notional, not counts of unique traders.
- **Scheduling.** [The background scanner](../entry_scan_scheduler.py) owns a single outstanding future. Result delivery is separate from submitting the next scan. [Session accounting](../runtime_safety.py) uses the 09:00 Asia/Seoul trading-day boundary.
- **Orders.** [AttemptLedger](../anchor_release_strategy.py) persists an order attempt before the adapter call. An ambiguous response is not permission to resubmit. [TradingBot](../trading_bot.py) retains execution estimates and recovery logic for an injected paper adapter. A separate [SQLite example](../base_swing_book.py) extracts the intent and fill transitions without the original sizing and exit rules.
- **Research.** [Dataset construction](../pattern_dataset_builder.py) now omits features from the label candle. [Training](../train_pattern_model.py) splits whole timestamps across tickers. The default histogram classifier uses scikit-learn; alternative LightGBM and XGBoost backends are optional. No model or historical input data is included.
- **Observability.** The [GRU worker](../rnn_shadow.py) is for observation only. Its feature schema and label handling are public; model artifacts and operating configuration are not. [Templates](../templates/) are historical UI excerpts, not a deployed monitoring server.

## Tests worth reading

| Suite | Failure case |
| --- | --- |
| [Time grid](../tests/test_ohlcv_timegrid.py) | Missing time slots, shifted four-hour bars or UTC/KST confusion |
| [Streaming](../tests/test_healthy_breakout_candle_stream.py) | Stream delivery and candle consistency |
| [Entry pipeline](../tests/test_entry_pipeline_reliability.py) | Interrupted acknowledgement, restart, concurrent attempts and daily refresh |
| [Order transport](../tests/test_order_query_transport.py) | Request serialization and transport failures |
| [Public replay](../tests/test_public_replay.py) | Future-data contamination, incomplete depth, ledger replay and net cost accounting |
| [Training](../tests/test_pattern_dataset.py) | Label leakage and a timestamp split across training and evaluation |

These tests exercise the public code, not live trading outcomes. The [research archive](RESEARCH_INDEX.md) explains which historical results failed to generalize.
