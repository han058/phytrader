# Volume-Breakout Entry Research

## Question

Can information available while a five-minute volume breakout is forming distinguish events that reach a profit target before a stop, without waiting until most of the move has elapsed?

## Study design

The study combined completed five-minute anchors with finer-grained minute paths, causal candle and activity features, chronological train/calibration/test periods, ticker-independent pooled models, and conservative round-trip costs. Same-bar target/stop ambiguity was resolved against the strategy. Existing gates, early-event models, pullback entries, maturation features, and simple rules were compared.

## Findings

- Several models that appeared promising during discovery or calibration weakened in the untouched later period.
- A model could predict that a volume event would mature without predicting whether the remaining path would avoid a tight stop.
- Completed-bar confirmation sometimes selected continuation after a substantial part of the move had already happened.
- More complex features and cross-venue context did not produce stable out-of-sample improvement in this run.
- Candle data cannot reconstruct within-minute order flow such as ask depletion, bid replenishment, or aggressive-trade sequence.

## Interpretation and status

Breakout quality and entry quality are separate prediction problems. Relative volume, candle rejection, prior trend, and distance to invalidation must be evaluated together at the actual entry point. This run did not identify a production-ready candle-only feature; it does not rule out the event family.
