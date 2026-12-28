# Market Data and Quantitative Research

A public portfolio excerpt from a private Upbit KRW spot trading system. It demonstrates market-data engineering and research validation without publishing the live trading policy.

## Included

- OHLCV normalization on elapsed time, preserving synthetic no-trade intervals.
- A process-shared request-rate limiter.
- Selected aggregate research summaries and validation principles.

## Deliberately omitted

The production runner, order-management path, live entry and exit rules, ticker-specific configurations, capital allocation policy, deployment settings, and private datasets are not included. This repository cannot place trades and is not a runnable copy of the live bot.

## Research

The archive records useful observations as well as failed or inconclusive tests. It distinguishes candidate coverage from selection skill, and discovery performance from later-period validation. The summaries omit private per-trade records and raw market caches.

See [`portfolio/RESEARCH_INDEX.md`](portfolio/RESEARCH_INDEX.md) for the selected studies and their status.

## Validation

Run the retained data-normalization tests with:

```sh
python -m pytest tests/test_ohlcv_timegrid.py
```

## Public history

The public history retains selected data-engineering development and research summaries. Production strategy source, rule-bearing tests, and configuration history have been removed from the public lineage. Commit IDs therefore differ from the private project.

No license granting reuse is provided.
