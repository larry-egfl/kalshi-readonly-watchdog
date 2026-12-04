#!/usr/bin/env python3
"""
Kalshi Read-Only Watchdog (Public REST API, No Auth Required)
1. rule-diff: Detect quiet wording changes in recurring series rules + timing gaps.
2. window:    Monitor short-duration series open windows with HTTP 5xx safety & adaptive polling.
3. depth-log: Capture orderbook spread and depth decay during the final N seconds before close.
"""

import argparse
import csv
import difflib
import os
import re
import sys
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

import requests

BASE_URL = "https://external-api.kalshi.com/trade-api/v2"
HEADERS = {"Accept": "application/json", "User-Agent": "kalshi-readonly-watchdog/0.4"}

# Regex patterns to mask expected rolling values (dates, months, times, signed strike numbers)
MONTHS = (
    r"(?:Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|Jun(?:e)?|"
    r"Jul(?:y)?|Aug(?:ust)?|Sep(?:tember)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)"
)
FULL_MONTHS_CAP = (
    r"(?:January|February|March|April|May|June|"
    r"July|August|September|October|November|December)"
)
NORMALIZE_PATTERNS = [
    (re.compile(rf"\b{MONTHS}\s+\d{{1,2}}(?:st|nd|rd|th)?(?:,\s*\d{{4}})?\b", re.I), "<DATE>"),
    (re.compile(rf"\b{MONTHS}\s+\d{{4}}\b", re.I), "<DATE>"),
    (re.compile(r"\b\d{4}-\d{2}-\d{2}\b"), "<DATE>"),
    (re.compile(r"\b\d{1,2}/\d{1,2}/\d{2,4}\b"), "<DATE>"),
    (re.compile(r"\b\d{1,2}:\d{2}(?::\d{2})?\s*(?:AM|PM)?\s*(?:EST|EDT|ET|UTC|CST|PST)?\b", re.I), "<TIME>"),
    (re.compile(rf"\b{FULL_MONTHS_CAP}\b"), "<MONTH>"),
    (re.compile(r"\bQ[1-4]\b"), "<QUARTER>"),
    (re.compile(r"(?<![A-Za-z0-9])[+-]?\$?\d[\d,]*(?:\.\d+)?%?(?:°[FC]?)?"), "<NUM>"),
]


def parse_iso(ts: Optional[str]) -> Optional[datetime]:
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return None


def fmt_utc(dt: Optional[datetime]) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC") if dt else "N/A"


def fetch_json(
    path: str,
    params: Optional[Dict[str, Any]] = None,
    retries: int = 3,
    backoff: float = 2.0,
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    url = f"{BASE_URL}{path}"
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, params=params, headers=HEADERS, timeout=10)
            if 500 <= resp.status_code < 600:
                err = f"HTTP {resp.status_code} (server error)"
                if attempt < retries:
                    time.sleep(backoff * attempt)
                    continue
                return None, err
            if resp.status_code == 429:
                err = "HTTP 429 (rate limited)"
                if attempt < retries:
                    time.sleep(backoff * attempt * 2)
                    continue
                return None, err
            resp.raise_for_status()
            return resp.json(), None
        except requests.RequestException as exc:
            err = f"Network error: {exc}"
            if attempt < retries:
                time.sleep(backoff * attempt)
                continue
            return None, err
    return None, "Exhausted retries"


def send_webhook(webhook_url: Optional[str], message: str) -> None:
    if not webhook_url:
        return
    payload = {"content": message, "text": message}
    try:
        requests.post(webhook_url, json=payload, timeout=5)
    except requests.RequestException as exc:
        print(f"[WARN] Webhook delivery failed: {exc}", file=sys.stderr)


# =====================================================================
# Mode 1: Recurring Market Rule-Diff + Close/Expiration Gap Checker
# =====================================================================

def normalize_rule_text(text: str) -> str:
    cleaned = " ".join(text.split())
    for pattern, token in NORMALIZE_PATTERNS:
        cleaned = pattern.sub(token, cleaned)
    return cleaned


def extract_rules_blob(market: Dict[str, Any]) -> str:
    primary = (market.get("rules_primary") or "").strip()
    secondary = (market.get("rules_secondary") or "").strip()
    parts = [f"[PRIMARY]\n{primary}"]
    if secondary:
        parts.append(f"[SECONDARY]\n{secondary}")
    return "\n\n".join(parts)


def dedupe_and_sort_events(markets: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    by_event: Dict[str, Dict[str, Any]] = {}
    for m in markets:
        ev = m.get("event_ticker") or m.get("ticker")
        if ev not in by_event:
            by_event[ev] = m
    return sorted(
        by_event.values(),
        key=lambda m: (
            parse_iso(m.get("close_time"))
            or parse_iso(m.get("open_time"))
            or datetime.min.replace(tzinfo=timezone.utc)
        ),
    )


def run_rule_diff(series_list: List[str], raw: bool = False, webhook: Optional[str] = None) -> None:
    for series in series_list:
        print(f"\n{'=' * 72}\n[RULE-DIFF] Series: {series}")
        open_data, open_err = fetch_json(
            "/markets", params={"series_ticker": series, "status": "open", "limit": 200}
        )
        settled_data, settled_err = fetch_json(
            "/markets", params={"series_ticker": series, "status": "settled", "limit": 200}
        )
        if (open_err or not open_data) and (settled_err or not settled_data):
            print(f"  [UNKNOWN] Failed to fetch markets: open={open_err}, settled={settled_err}")
            continue

        open_events = dedupe_and_sort_events((open_data or {}).get("markets", []))
        open_keys = {m.get("event_ticker") or m.get("ticker") for m in open_events}
        settled_events = [
            m for m in dedupe_and_sort_events((settled_data or {}).get("markets", []))
            if (m.get("event_ticker") or m.get("ticker")) not in open_keys
        ]

        if settled_events and open_events:
            prev_m, curr_m = settled_events[-1], open_events[0]
        elif len(open_events) >= 2:
            prev_m, curr_m = open_events[0], open_events[1]
        elif len(settled_events) >= 2:
            prev_m, curr_m = settled_events[-2], settled_events[-1]
        else:
            count = len(open_events) + len(settled_events)
            print(f"  Only {count} open/settled event found; need >=2 to diff.")
            continue

        print(f"  Previous : {prev_m.get('ticker')} (close: {prev_m.get('close_time')}, status: {prev_m.get('status')})")
        print(f"  Latest   : {curr_m.get('ticker')} (close: {curr_m.get('close_time')}, status: {curr_m.get('status')})")

        close_dt = parse_iso(curr_m.get("close_time"))
        exp_dt = parse_iso(curr_m.get("expected_expiration_time"))
        can_early = curr_m.get("can_close_early")
        print(
            f"  Timing   : close={fmt_utc(close_dt)} | expected_exp={fmt_utc(exp_dt)} "
            f"| can_close_early={can_early}"
        )
        if close_dt and exp_dt:
            gap_min = (exp_dt - close_dt).total_seconds() / 60.0
            if abs(gap_min) >= 1:
                direction = "BEFORE" if gap_min > 0 else "AFTER"
                print(
                    f"  [TIMING NOTE] close_time is {abs(gap_min):.1f} min {direction} "
                    f"expected_expiration_time"
                )

        prev_raw = extract_rules_blob(prev_m)
        curr_raw = extract_rules_blob(curr_m)
        prev_cmp = prev_raw if raw else normalize_rule_text(prev_raw)
        curr_cmp = curr_raw if raw else normalize_rule_text(curr_raw)

        if prev_cmp == curr_cmp:
            mode_label = "raw" if raw else "normalized (dates/months/numbers masked)"
            print(f"  [OK] No structural rule wording drift detected ({mode_label}).")
        else:
            diff_lines = list(
                difflib.unified_diff(
                    prev_cmp.splitlines(),
                    curr_cmp.splitlines(),
                    fromfile=prev_m.get("ticker", "prev"),
                    tofile=curr_m.get("ticker", "curr"),
                    lineterm="",
                )
            )
            diff_text = "\n".join(diff_lines)
            print("  [ALERT] RULE WORDING DRIFT DETECTED:")
            print(diff_text)
            send_webhook(
                webhook,
                f"[Kalshi Rule Drift] {series}: {prev_m.get('ticker')} -> {curr_m.get('ticker')}\n"
                f"```diff\n{diff_text[:1500]}\n```",
            )


# =====================================================================
# Mode 2: Short-Duration Window Health Monitor (Adaptive REST Polling)
# =====================================================================

def inspect_series_window(series: str) -> Dict[str, Any]:
    now = datetime.now(timezone.utc)
    open_data, err = fetch_json("/markets", params={"series_ticker": series, "status": "open", "limit": 20})
    if err or open_data is None:
        return {"series": series, "state": "UNKNOWN", "reason": err, "seconds_to_close": None}

    open_markets = open_data.get("markets", [])
    if open_markets:
        open_markets.sort(key=lambda m: parse_iso(m.get("close_time")) or datetime.max.replace(tzinfo=timezone.utc))
        m = open_markets[0]
        close_dt = parse_iso(m.get("close_time"))
        secs_left = (close_dt - now).total_seconds() if close_dt else None
        return {
            "series": series,
            "state": "OPEN",
            "ticker": m.get("ticker"),
            "close_time": fmt_utc(close_dt),
            "close_dt": close_dt,
            "seconds_to_close": secs_left,
        }

    next_data, next_err = fetch_json(
        "/markets", params={"series_ticker": series, "status": "unopened", "limit": 20}
    )
    if next_err or next_data is None:
        return {
            "series": series,
            "state": "NO_OPEN_WINDOW",
            "next_open": f"UNKNOWN ({next_err})",
            "seconds_to_close": None,
        }

    upcoming = next_data.get("markets", [])
    upcoming = [m for m in upcoming if parse_iso(m.get("open_time"))]
    upcoming.sort(key=lambda m: parse_iso(m.get("open_time")))
    if upcoming:
        nxt = upcoming[0]
        open_dt = parse_iso(nxt.get("open_time"))
        return {
            "series": series,
            "state": "NO_OPEN_WINDOW",
            "next_ticker": nxt.get("ticker"),
            "next_open": fmt_utc(open_dt),
            "seconds_to_close": None,
        }

    return {
        "series": series,
        "state": "NO_OPEN_WINDOW",
        "next_open": "None scheduled in API response",
        "seconds_to_close": None,
    }


def run_window_monitor(
    series_list: List[str],
    slow_interval: int,
    fast_interval: int,
    tighten_mins: float,
    once: bool,
    webhook: Optional[str],
) -> None:
    last_states: Dict[str, str] = {}

    while True:
        ts = fmt_utc(datetime.now(timezone.utc))
        min_secs_to_close: Optional[float] = None
        print(f"\n[{ts}] Polling {len(series_list)} series...")

        for series in series_list:
            res = inspect_series_window(series)
            state = res["state"]
            prev_state = last_states.get(series)

            if state == "OPEN":
                left = res["seconds_to_close"]
                left_str = f"{left:.0f}s left" if left is not None else "unknown"
                line = f"  {series}: OPEN | {res['ticker']} | closes {res['close_time']} ({left_str})"
                if left is not None and left >= 0:
                    min_secs_to_close = left if min_secs_to_close is None else min(min_secs_to_close, left)
            elif state == "NO_OPEN_WINDOW":
                line = (
                    f"  {series}: NO_OPEN_WINDOW | next={res.get('next_ticker', 'N/A')} "
                    f"opens at {res.get('next_open')}"
                )
            else:
                line = f"  {series}: UNKNOWN (not closed!) | {res.get('reason')}"

            print(line)

            if prev_state is not None and prev_state != state:
                alert = f"[Kalshi Window Transition] {series}: {prev_state} -> {state}\n{line.strip()}"
                print(f"  >>> {alert}")
                send_webhook(webhook, alert)
            last_states[series] = state

        if once:
            break

        if min_secs_to_close is not None and min_secs_to_close <= tighten_mins * 60:
            sleep_s = fast_interval
            mode_note = f"FINAL {tighten_mins:.0f}m TIGHTENED"
        else:
            sleep_s = slow_interval
            mode_note = "NORMAL"

        print(f"  Next poll in {sleep_s}s ({mode_note})...")
        time.sleep(sleep_s)


# =====================================================================
# Mode 3: Final-Seconds Orderbook Spread & Depth Decay Logger
# =====================================================================

def parse_orderbook_side(levels: Any, is_dollars: bool = False) -> List[Tuple[float, float]]:
    """
    Normalize Kalshi orderbook levels [[price, qty], ...] into [(price_cents, qty), ...]
    sorted highest price first. Supports both orderbook_fp (*_dollars) and legacy cents.
    """
    parsed: List[Tuple[float, float]] = []
    if not isinstance(levels, list):
        return parsed
    scale = 100.0 if is_dollars else 1.0
    for item in levels:
        price_val: Optional[float] = None
        qty_val: Optional[float] = None
        if isinstance(item, (list, tuple)) and len(item) >= 2:
            try:
                price_val = float(item[0]) * scale
                qty_val = float(item[1])
            except (TypeError, ValueError):
                continue
        elif isinstance(item, dict) and "price" in item and "quantity" in item:
            try:
                price_val = float(item["price"]) * scale
                qty_val = float(item["quantity"])
            except (TypeError, ValueError):
                continue
        if price_val is not None and qty_val is not None and qty_val > 0:
            parsed.append((round(price_val, 2), round(qty_val, 2)))
    parsed.sort(key=lambda x: x[0], reverse=True)
    return parsed


def snapshot_orderbook(ticker: str) -> Optional[Dict[str, Any]]:
    data, err = fetch_json(f"/markets/{ticker}/orderbook", retries=1)
    if err or not data:
        return None

    if "orderbook_fp" in data and isinstance(data["orderbook_fp"], dict):
        ob = data["orderbook_fp"]
        yes_bids = parse_orderbook_side(ob.get("yes_dollars"), is_dollars=True)
        no_bids = parse_orderbook_side(ob.get("no_dollars"), is_dollars=True)
    else:
        ob = data.get("orderbook") or data
        if "yes_dollars" in ob or "no_dollars" in ob:
            yes_bids = parse_orderbook_side(ob.get("yes_dollars"), is_dollars=True)
            no_bids = parse_orderbook_side(ob.get("no_dollars"), is_dollars=True)
        else:
            yes_bids = parse_orderbook_side(ob.get("yes"), is_dollars=False)
            no_bids = parse_orderbook_side(ob.get("no"), is_dollars=False)

    best_yes_bid = yes_bids[0][0] if yes_bids else None
    best_yes_qty = yes_bids[0][1] if yes_bids else 0.0
    best_no_bid = no_bids[0][0] if no_bids else None
    best_no_qty = no_bids[0][1] if no_bids else 0.0

    # Binary option identity: Best Yes Ask = 100c - Best No Bid
    implied_yes_ask = round(100.0 - best_no_bid, 2) if best_no_bid is not None else None
    spread = (
        round(implied_yes_ask - best_yes_bid, 2)
        if (implied_yes_ask is not None and best_yes_bid is not None)
        else None
    )

    top3_yes_qty = round(sum(q for _, q in yes_bids[:3]), 2)
    top3_no_qty = round(sum(q for _, q in no_bids[:3]), 2)

    return {
        "best_yes_bid": best_yes_bid,
        "best_yes_qty": best_yes_qty,
        "implied_yes_ask": implied_yes_ask,
        "best_no_qty": best_no_qty,
        "spread_cents": spread,
        "top3_yes_qty": top3_yes_qty,
        "top3_no_qty": top3_no_qty,
    }


def run_depth_logger(
    series: str,
    windows: int,
    final_secs: int,
    interval: float,
    csv_path: str,
) -> None:
    file_exists = os.path.exists(csv_path)
    csv_file = open(csv_path, "a", newline="", encoding="utf-8")
    writer = csv.writer(csv_file)
    if not file_exists:
        writer.writerow([
            "timestamp_utc",
            "series",
            "ticker",
            "secs_to_close",
            "best_yes_bid_c",
            "implied_yes_ask_c",
            "spread_cents",
            "top_bid_qty",
            "top_ask_qty",
            "top3_yes_qty",
            "top3_no_qty",
        ])

    completed = 0
    seen_tickers: Set[str] = set()
    print(f"[DEPTH-LOG] Watching {series} | target={windows} windows | final {final_secs}s every {interval}s -> {csv_path}")

    try:
        while completed < windows:
            win = inspect_series_window(series)
            if win["state"] != "OPEN":
                print(f"[{fmt_utc(datetime.now(timezone.utc))}] {series} is {win['state']} (next: {win.get('next_open', 'N/A')}). Waiting 15s...")
                time.sleep(15)
                continue

            ticker = win["ticker"]
            close_dt: datetime = win["close_dt"]
            secs_left = (close_dt - datetime.now(timezone.utc)).total_seconds()

            # Skip already-captured or just-expired tickers lingering in API cache
            if ticker in seen_tickers or secs_left <= 0:
                print(f"[{fmt_utc(datetime.now(timezone.utc))}] Waiting for next fresh window (skipping {ticker})...")
                time.sleep(5)
                continue

            if secs_left > final_secs:
                wait_s = min(max(secs_left - final_secs, 1.0), 30.0)
                print(f"[{fmt_utc(datetime.now(timezone.utc))}] {ticker}: {secs_left:.0f}s to close — sleeping {wait_s:.0f}s until final {final_secs}s...")
                time.sleep(wait_s)
                continue

            print(f"\n>>> Capturing final {final_secs}s of {ticker} (closes {fmt_utc(close_dt)})...")
            samples = 0
            while True:
                now = datetime.now(timezone.utc)
                rem = (close_dt - now).total_seconds()
                if rem < -1.0:
                    break
                snap = snapshot_orderbook(ticker)
                ts_str = now.strftime("%Y-%m-%d %H:%M:%S")
                if snap:
                    bid_s = f"{snap['best_yes_bid']:.2f}c" if snap["best_yes_bid"] is not None else "None"
                    ask_s = f"{snap['implied_yes_ask']:.2f}c" if snap["implied_yes_ask"] is not None else "None"
                    spr_s = f"{snap['spread_cents']:.2f}c" if snap["spread_cents"] is not None else "N/A"
                    print(
                        f"  T-{max(rem, 0):4.1f}s | bid={bid_s:>7} (x{snap['best_yes_qty']:.1f}) | "
                        f"ask={ask_s:>7} (x{snap['best_no_qty']:.1f}) | spread={spr_s:>6} | "
                        f"top3_depth={snap['top3_yes_qty']:.1f}/{snap['top3_no_qty']:.1f}"
                    )
                    writer.writerow([
                        ts_str,
                        series,
                        ticker,
                        round(rem, 1),
                        snap["best_yes_bid"],
                        snap["implied_yes_ask"],
                        snap["spread_cents"],
                        snap["best_yes_qty"],
                        snap["best_no_qty"],
                        snap["top3_yes_qty"],
                        snap["top3_no_qty"],
                    ])
                    csv_file.flush()
                    samples += 1
                else:
                    print(f"  T-{max(rem, 0):4.1f}s | orderbook unavailable/empty")

                time.sleep(interval)

            seen_tickers.add(ticker)
            if samples > 0:
                completed += 1
                print(f"<<< Completed window {completed}/{windows} ({ticker}, {samples} snapshots saved).")
            time.sleep(5)
    finally:
        csv_file.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Kalshi Read-Only Watchdog (Rule-Diff, Window Health & Depth Logger)")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_diff = sub.add_parser("rule-diff", help="Diff rules text between consecutive events in recurring series")
    p_diff.add_argument("--series", nargs="+", default=["KXHIGHNY", "KXBTC15M"], help="Series tickers to inspect")
    p_diff.add_argument("--raw", action="store_true", help="Disable date/number normalization and show raw diff")
    p_diff.add_argument("--webhook", default=None, help="Optional Discord/Slack webhook URL for alerts")

    p_win = sub.add_parser("window", help="Monitor open trading windows with 5xx safety & adaptive polling")
    p_win.add_argument("--series", nargs="+", default=["KXBTC15M"], help="Short-duration series tickers")
    p_win.add_argument("--slow", type=int, default=60, help="Normal polling interval in seconds (default: 60)")
    p_win.add_argument("--fast", type=int, default=15, help="Tightened polling interval near close (default: 15)")
    p_win.add_argument("--tighten-mins", type=float, default=5.0, help="Minutes before close to tighten polling")
    p_win.add_argument("--once", action="store_true", help="Run a single check and exit")
    p_win.add_argument("--webhook", default=None, help="Optional Discord/Slack webhook URL for state alerts")

    p_dep = sub.add_parser("depth-log", help="Log orderbook spread & top-of-book depth in the final seconds")
    p_dep.add_argument("--series", default="KXBTC15M", help="Short-duration series ticker (default: KXBTC15M)")
    p_dep.add_argument("--windows", type=int, default=3, help="Number of windows to capture (default: 3)")
    p_dep.add_argument("--final-secs", type=int, default=60, help="Capture window before close in seconds (default: 60)")
    p_dep.add_argument("--interval", type=float, default=2.0, help="Sampling interval in seconds (default: 2.0)")
    p_dep.add_argument("--csv", default="depth_log.csv", help="Output CSV path (default: depth_log.csv)")

    args = parser.parse_args()
    if args.cmd == "rule-diff":
        run_rule_diff(args.series, raw=args.raw, webhook=args.webhook)
    elif args.cmd == "window":
        run_window_monitor(
            args.series,
            slow_interval=args.slow,
            fast_interval=args.fast,
            tighten_mins=args.tighten_mins,
            once=args.once,
            webhook=args.webhook,
        )
    elif args.cmd == "depth-log":
        run_depth_logger(
            series=args.series,
            windows=args.windows,
            final_secs=args.final_secs,
            interval=args.interval,
            csv_path=args.csv,
        )


if __name__ == "__main__":
    main()
