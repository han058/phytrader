# Profit-Preserving Exit Research

## Question

Can an exit rule improve realized outcomes while preserving trades that the existing protection already closes profitably?

## Study design

Historical positions were replayed with original entry times, signal-owned targets, structural invalidation, and holding limits held fixed. Native lower-timeframe paths were used only where coverage and aggregation checks passed. Fees, tick-size changes, adverse execution stress, missing bars, and same-bar stop/target ambiguity were included. Candidate exits were compared with the existing protection rather than evaluated in isolation.

## Findings

- A time-based stall alone was not a reliable reason to exit; some positions reached their original target after pausing.
- Fast continuation after a target touch had too few verified examples to support a general runner rule.
- Replacing established protection sacrificed previously profitable outcomes.
- Additive conditions were less damaging than replacement, but did not show a stable universal improvement.
- Candle-level replay is not proof of executable fills; order cancellation, bid depth, and realized fill accounting remain separate concerns.

## Interpretation and status

Exit quality is a non-regression problem as well as an average-return problem. A candidate must show both the losses it avoids and the winners it cuts. Per-trade examples and private local artifacts are intentionally omitted from this summary.
