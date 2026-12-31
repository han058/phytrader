# phytrader

Python engineering portfolio for a live Upbit spot trading system and a read-only Korean equity research console. It covers market data, order recovery, broker reconciliation and publication of session-specific charts. The executable replay runs **offline** on synthetic candles.

[![Cetus console: separate execution and observation health](portfolio/screens/overview.jpg)](portfolio/CONSOLE.md)

**[Cetus 운영 화면과 설계 사례 · 한국어](portfolio/CONSOLE.md)** · [Architecture](portfolio/ARCHITECTURE.md) · [Research archive](portfolio/RESEARCH_INDEX.md)

The screenshots are cropped from the running application. Private account views, trading rules, the hosted gateway and all credentials are excluded.

## Try it

Python 3.11 on macOS or Linux. The interprocess limiter uses POSIX file locks.

```sh
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python auto_runner.py
python -m pytest -q
```

The replay needs no keys, exchange connection, accounts or data downloads. It closes two example positions and leaves one open. The report excludes that final position and shows an arithmetic sum of closed-trade returns, not an equity curve. The synthetic example illustrates mechanics, not historical performance.

## Code tour

| Engineering problem | Implementation | What to inspect |
| --- | --- | --- |
| A stale instrument remains on a watchlist | [Market selection](ticker_selector.py) | Intersect with active KRW listings before candle reads and report missing instruments separately. |
| Summary and detail pages refresh at different times | [Stock snapshots](stock_snapshot.py), [tests](tests/test_stock_snapshot.py) | Match a chart to its session, coalesce unchanged reports and reject an older publication. |
| Incomplete broker history resembles a real gain | [Broker reports](account_reports.py), [trade history](coin_reports.py), [tests](tests/test_coin_reports.py) | Split saturated pages, reconcile totals and leave carried-in cost unknown. |
| An exchange omits intervals without trades | [Time grid](ohlcv_timegrid.py), [market data](ticker_selector.py) | Keep the exchange's candle phase and distinguish a missing interval from a traded doji. |
| A stream reconnects while scans are running | [WebSocket](healthy_breakout_candle_stream.py), [scheduler](entry_scan_scheduler.py), [runner](auto_runner.py) | Recover candle updates, avoid overlapping requests and preserve the original scan time. |
| A request may have succeeded without a response | [Attempt ledger](anchor_release_strategy.py), [order reconciliation](trading_bot.py), [read adapter](upbit_api.py) | Record an attempt before submission; reconcile acknowledgements and residual orders. |
| A process restarts between intent and fill | [SQLite ledger](base_swing_book.py) | Reject stale sell intents and apply a terminal fill only once, even after partial execution. |
| An experiment accidentally sees the future | [Dataset](pattern_dataset_builder.py), [training](train_pattern_model.py), [replay](backtest.py) | Separate features from labels, split by timestamp and exclude the exit candle's subsequent low. |
| A model must not block the trading loop | [Observation worker](rnn_shadow.py), [portable inference](rnn_shadow_model.py) | Keep observation and deferred outcome labels independent of entry permission. |

See the [architecture and test guide](portfolio/ARCHITECTURE.md) and [five research summaries](portfolio/RESEARCH_INDEX.md), including negative results.

## Public boundary

The infrastructure is selected and adapted from the original code. [The EMA policy](strategy.py), its sample parameters and the offline runner entry point are for demonstration only. The provided exchange adapter has no order-writing implementation. Some standalone data utilities can read public market data; the notifier is optional. Neither is needed by the replay.

Production signal combinations, tuned thresholds, per-asset overrides, sizing and exit policies, model weights, raw account data, credentials and deployment settings are not distributed.

## History

The original development line is represented by 552 sanitized commits with the original dates, parent relationships and merges. In 86 commits there is a public file change. The other 466 carry a `History only` note because their changes do not appear in the public tree. Subjects were generalized where necessary, author contact details replaced with GitHub's no-reply address, and commit IDs changed. Intermediate snapshots are historical excerpts, not standalone releases.

The earlier 10-commit public showcase is retained as a merge parent. Subsequent public adaptations are separate from the reconstructed line.

No license granting reuse is provided.
