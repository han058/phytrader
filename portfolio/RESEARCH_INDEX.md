# Research Archive

Selected studies from the local research workspace are summarized here. Raw exchange caches, account ledgers, intermediate model outputs, and generated chart collections are excluded. A rejected or exploratory result is not a production recommendation.

| Topic | Question | Outcome | Record |
| --- | --- | --- | --- |
| Morning leader identification | Can the eventual session leader be selected early from price and turnover ranks? | A broad watchlist often contains the eventual leader, but early rank does not reliably select one candidate to buy. | [Opening leader feasibility](research/opening_leader_feasibility.md) |
| Short-lag cross-asset following | Does one asset's short-term move provide a repeatable executable lead for another? | Discovery relationships and pooled models weakened in later periods after costs. | [Alpha lead-lag](research/alpha_lead_lag.md) |
| Volume-breakout entries | Can causal candle features select breakouts with favorable target-before-stop paths? | Attractive discovery results degraded out of sample; candle-only maturation did not resolve the stop-path problem. | [Volume breakout](research/volume_breakout.md) |
| Profit-preserving exits | Can an exit improvement protect more gains without damaging existing winners? | Replacement and additive variants did not show a stable universal improvement against the incumbent baseline. | [Profit-exit research](research/profit_exit_research.md) |
| Chart-defined breakout shape | Does a rising-trend second-volume expansion match the intended visual event? | The detector must preserve relative volume and candle rejection; broad lookalikes are not valid evidence. | [Chart-shape validation](research/chart_shape_validation.md) |

## Validation principles

- Freeze the event definition before evaluating outcomes.
- Use causal features available at the actual decision time.
- Evaluate intratrade paths, not only close-to-close returns.
- Include fees, tick size, spread, and execution stress where data supports it.
- Separate discovery, selection, and untouched forward evaluation.
- Report opportunities captured and winners rejected, not only win rate.
- Preserve failed studies to make selection bias visible.

These summaries are based on local reports and have not all been independently rerun from the excluded raw caches.
