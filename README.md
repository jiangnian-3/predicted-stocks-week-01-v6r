# Solstice Momentum Equity v6r — offline candidate

This directory is a new, independent candidate based on v5 safety mechanics and the written data audit. It is **offline, unbound, and not submit-ready**: no `PREDICTED.json`, agent, bind, transcript bundle, or submission is included. `main.ts` is the deterministic network-isolated wrapper; it copies only the root `PREDICTED.json` to `/output/PREDICTED.json`.

## Signals and targets

Fresh BiQuote underlying data is limited to AAPL, MSFT, NVDA, ORCL, and META. The price proxy combines aligned 5m/15m/45m momentum and daily change; 5m OHLC uses completed bars only. The opening-range breakout requires the first three closed 5m bars and three later closes beyond their range. A 14-period RSI reversal is allowed only in the direction of the broader trend. Cross-sectional centering gives relative strength. Volatility-normalized confidence bounds sizing. BiQuote news counts and nearby high-impact US calendar timestamps provide at most a small intensity multiplier; they never choose direction, and raw titles/headlines are not persisted or logged. Event endpoints are best-effort: unavailable fields contribute no catalyst boost. No tick-volume/VWAP, analyst revisions, options-flow, or social sentiment are used.

Four long-only directional pairs are SOXL/SOXS, TQQQ/SQQQ, UPRO/SPXU, and TECL/TECS. A bearish signal selects the inverse ETF as a long position; no direct shorts are opened. Each active family targets about 40% of equity, with confidence premium up to 50% per directional leg. Two supported families can target at least 80%; one-family and missing/invalid-signal cases are explicit exceptions, never filled with an invented signal. Aggregate ETF target exposure is capped at 95%; stock core targets are 1% each, 5% total. Adds are progressive: at most 15% of equity per ETF order and one order per cycle. Reductions and close-first family flips take priority and are not add-capped.

A fresh official predicted.gg mark is required for sizing or selling existing positions. A per-family/direction trailing guard arms only after +2% from average entry, then trims that family/direction to at most 7.5% residual after a fresh 4% pullback from its peak. Stale/missing marks cannot arm or clear a guard; only fresh neutral/opposing signal logic releases it. Trading is regular-session only, with polling but no orders while closed; Dec 24, 2026 closes at 13:00 ET.

## Safety and verification

The v5 singleton lock, owner-only atomic state, persisted pending requests, idempotent order reconciliation, stale mark checks, and `mf1.<commit8>.<n>` tags are retained. Order requests explicitly carry `position_effect=open|close`; no order is issued outside the NYSE regular session. All use is virtual paper trading, not real-money advice. Leveraged and inverse ETFs can lose value rapidly and are not calibrated forecasts.

Run offline checks from the project root:

```sh
python3 build/v6r-runner-tests.py
python3 -m py_compile build/repo-v6r/live_runner.py
node build/repo-v6r/main.ts
```

The entrypoint determinism test uses a test-only fixture in a temporary directory; the repository itself deliberately has no bind file.

## Fresh rebuild evidence
This v6r source was rebuilt in a separate builder session after the prior v6 refinement record was lost to a VM restart. The session export is preserved at `build/v6r-builder-session-89d3dd9d.jsonl` for bundle review; it is a raw harness record, not a substitute for the official kit bundle. It contains a transport-error termination, so a real bundle must still be generated and checked from a complete recognized run before submission.
