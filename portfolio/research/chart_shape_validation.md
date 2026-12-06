# Chart-Shape Validation Protocol

## Hypothesis

A rising five-minute trend can pause after an initial high-volume breakout, then continue when a later bullish expansion clears the earlier breakout high. The continuation event must be judged relative to the initial impulse, not by image resemblance alone.

## Required context

- The pre-event trend and continuity, using only bars available before the decision.
- The earlier breakout candle and its high.
- Relative native coin volume and KRW turnover for the initial impulse and candidate continuation.
- Candidate body, close location, and upper-wick rejection.
- The sequence and duration of the intervening pullback or consolidation.
- The post-entry price path under realistic fees, tick size, and adverse execution.

A candidate is not a match merely because it has a large candle, expanding band, or similar chart colors. A continuation candle with materially weaker participation than the anchor, or one that clears the level only through a strongly rejected wick, should not be presented as an uncomplicated buy example. Empty time slots must remain distinct from traded dojis.

## Status

This is a detector-validation protocol, not a validated trading rule. Candidate charts should be reviewed without future outcomes visible before performance is interpreted. Raw image galleries and candle caches are excluded from this repository.
