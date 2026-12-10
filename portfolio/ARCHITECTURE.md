# System Architecture

The private system separates market data, candidate evaluation, order execution, and position management. This portfolio keeps only components that are useful to review without disclosing the live policy.

## Retained Components

`ohlcv_timegrid.py` normalizes sparse exchange candles onto elapsed-time intervals. Missing intervals carry forward the last close, have zero traded flow, and are marked synthetic so downstream analysis does not confuse inactivity with a traded doji.

`upbit_rate_limiter.py` coordinates request slots across local processes using a shared lock and sliding time window. Its request ceiling is configurable through an environment variable.

The research archive describes event-first study design, causal feature timing, chronological validation, execution costs, and the difference between candidate recall and a tradeable ranking rule.

## Private Production Boundary

The live signal registry, ticker-specific rules, exact thresholds, sizing, entry permission, order placement, and position exits remain in the private project. They are not represented by placeholder production code here; the public tree is intentionally non-operational.

## Validation Boundary

The retained tests cover only OHLCV grid behavior. They do not validate any live strategy or imply that a research result is ready for production.
