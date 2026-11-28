# kalshi-readonly-watchdog

Lightweight, read-only Python CLI for catching operational blind spots on Kalshi using only public REST endpoints (`external-api.kalshi.com/trade-api/v2`) — **no API keys, no private keys, zero order placement**.

Built from recurring live-trading friction points shared by Kalshi traders:

1. **Recurring market rule drift (`rule-diff`)**
   - Diffs `rules_primary` and `rules_secondary` between consecutive active/settled events in the same series.
   - Masks expected rolling values (dates, timestamps, strike prices/temperatures) so you only get alerted on actual wording changes.
   - Flags gaps between `close_time` and `expected_expiration_time` alongside `can_close_early`.
2. **Short-duration window health (`window`)**
   - Strictly separates `OPEN`, `NO_OPEN_WINDOW`, and `UNKNOWN`.
   - Treats transient HTTP `5xx` / network errors as `UNKNOWN` with backoff retry rather than falsely reporting a market as closed.
   - Queries `status=unopened` to surface the next scheduled open time during empty windows.
   - Adaptive REST polling: polls slowly early in the window (default `60s`) and tightens inside the final 5 minutes (`15s`).

## Quick Start

```bash
pip install -r requirements.txt

# 1. Check recurring series for quiet rule wording changes & close/expiration gaps
python kalshi_watchdog.py rule-diff --series KXHIGHNY KXBTC15M

# 2. Check current 15-minute window status once (drop --once for continuous adaptive polling)
python kalshi_watchdog.py window --series KXBTC15M --once

# Optional: pipe alerts to a Discord or Slack webhook
python kalshi_watchdog.py window --series KXBTC15M --webhook "[https://discord.com/api/webhooks/](https://discord.com/api/webhooks/)..."
```

## Sample Live Output

```text
[2026-11-28 07:06:11 UTC] Polling 1 series...
  KXBTC15M: OPEN | KXBTC15M-26NOV280215-15 | closes 2026-11-28 07:15:00 UTC (529s left)
```

```text
[RULE-DIFF] Series: KXHIGHNY
  Timing   : close=2026-11-29 06:00:00 UTC | expected_exp=2026-11-29 20:00:00 UTC | can_close_early=True
  [TIMING NOTE] close_time is 840.0 min BEFORE expected_expiration_time
  [OK] No structural rule wording drift detected (normalized (dates/numbers masked)).
```

## Notes / Next Ideas

- Use `--raw` on `rule-diff` to disable date/number masking and inspect the raw unified diff.
- Currently limited to public endpoints. Open an issue or reach out if you want authenticated read-only checks (e.g., spendable balance below `price_cap + fee`, stale resting orders near close, or custom Telegram/Discord alert pipelines).

## License

MIT