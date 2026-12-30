"""Solstice's retry-safe paper trader for large-cap signals and leveraged ETF pairs.

The make.fun sandbox runs main.ts, not this separately supervised worker.
"""
from __future__ import annotations

import fcntl as advisory
import http.client as wire
import json as document
import math as arithmetic
import os as process_env
import pathlib as filesystem
import statistics
import subprocess as shell
import time as clock
import urllib.error as request_errors
import urllib.parse as address
import urllib.request as transport
from datetime import datetime as Timestamp, time as WallTime, timezone as _timezone
from zoneinfo import ZoneInfo as Region

PREDICTED = "https://api.predicted.gg"
BIQUOTE = "https://biquote.io"
SYMBOL_SET = ("AAPL", "MSFT", "NVDA", "ORCL", "META")
ETF_FAMILIES = {
    "semiconductor": {
        "bull": "SOXL",
        "bear": "SOXS",
        "signals": ("NVDA", "MSFT"),
        "minimum": 2,
        "method": "mean",
    },
    "technology_growth": {
        "bull": "TQQQ",
        "bear": "SQQQ",
        "signals": SYMBOL_SET,
        "minimum": 3,
        "method": "median",
    },
    "broad_market": {
        "bull": "UPRO",
        "bear": "SPXU",
        "signals": ("AAPL", "MSFT", "ORCL"),
        "minimum": 2,
        "method": "mean",
    },
    "technology": {
        "bull": "TECL",
        "bear": "TECS",
        "signals": ("AAPL", "MSFT", "NVDA", "META"),
        "minimum": 3,
        "method": "mean",
    },
}
ETF_SYMBOLS = tuple(
    symbol
    for family in ETF_FAMILIES.values()
    for symbol in (family["bull"], family["bear"])
)
TRADE_SYMBOLS = SYMBOL_SET + ETF_SYMBOLS
EASTERN = Region("America/New_York")
UTC = _timezone.utc
SESSION_OPEN = WallTime(9, 30)
ORB_OPEN_RANGE_TIMES = (WallTime(9, 30), WallTime(9, 35), WallTime(9, 40))
SESSION_CLOSE = WallTime(16, 0)
SHORT_CLOSE = {"2026-12-24": WallTime(13, 0)}
MARKET_HOLIDAYS = {"2026-12-25"}
WINDOW_START = "2026-12-23T04:13:00Z"
MAX_QUOTE_AGE = 120
MAX_MARK_AGE = 120
MAX_MARK_FUTURE_SKEW = 5
POLL_GAP = 60
SAMPLE_GAP = 300
BIQUOTE_BAR_SECONDS = 300
MOMENTUM_LOOKBACK = 4200  # anchors span 15m/45m while retaining missed samples.
MOMENTUM_HORIZON_TOLERANCE = 420  # reject anchors more than 7m away from their intended horizon.
MAX_SIGNAL_SAMPLE_AGE = 420
SIGNAL_ENTRY_THRESHOLD = 0.0007
SIGNAL_FLIP_THRESHOLD = 0.0015
SEED_USD_CAP = 100.0
SEED_EQUITY_FRAC = 0.001
STOCK_CORE_FRAC = 0.01
ETF_BASE_FRAC = 0.70
ETF_CONFIDENCE_EXTRA_FRAC = 0.25
ETF_LEG_CAP_FRAC = 0.95
ETF_ADD_CAP_FRAC = 0.50
ETF_GROSS_CAP_FRAC = 1.80
COHERENCE_MIN_MARGIN_FRAC = 0.20
TRAIL_ARM_FRAC = 0.03
TRAIL_PULLBACK_FRAC = 0.06
TRAIL_RESIDUAL_FRAC = 0.05
V6R_CANDIDATE_ID = "v6r-offline-aggressive"
V6R_STATE_SCHEMA = 1
STOCK_CORE_FRAC = 0.01
STOCK_OVERLAY_CAP_FRAC = 0.35
STOCK_OVERLAY_NAME_CAP_FRAC = 0.12
TOTAL_GROSS_CAP_FRAC = ETF_GROSS_CAP_FRAC + STOCK_OVERLAY_CAP_FRAC
FINAL_ALLIN_START = Timestamp(2026, 12, 30, 20, 0, tzinfo=UTC)
FINAL_ALLIN_END = Timestamp(2026, 12, 30, 21, 0, tzinfo=UTC)
FINAL_ALLIN_DECISION_MAX_AGE = 300
FINAL_ALLIN_FALLBACK_MAX_AGE = MAX_SIGNAL_SAMPLE_AGE
FINAL_ALLIN_FALLBACK_VOLATILITY = 0.0008
REBALANCE_EPSILON_USD = 1.0
MIN_ADD_FRAC = 0.001


class ApiHttpError(RuntimeError):
    def __init__(self, status: int, path: str, detail: str, retry_after: str | None = None):
        super().__init__(f"HTTP {status} at {path}: {detail}")
        self.status = status
        self.retry_after = retry_after


def clock_utc() -> Timestamp:
    return Timestamp.now(UTC)


def note(message: str) -> None:
    local = clock_utc().astimezone(EASTERN).isoformat(timespec="seconds")
    print(f"[{local}] {message}", flush=True)


def json_call(url: str, token: str | None = None, body: dict | None = None) -> dict:
    raw = None if body is None else document.dumps(body, separators=(",", ":")).encode()
    headers = {"Accept": "application/json", "User-Agent": "SolsticeMomentumEquity/6r"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if raw is not None:
        headers["Content-Type"] = "application/json"
    request = transport.Request(url, data=raw, headers=headers, method="POST" if raw is not None else "GET")
    last_error = None
    for attempt in range(4):
        try:
            with transport.urlopen(request, timeout=8) as response:
                payload = response.read()
            parsed = document.loads(payload)
            if not isinstance(parsed, dict):
                raise ValueError("response was not a JSON object")
            return parsed
        except request_errors.HTTPError as failure:
            detail = failure.read(400).decode("utf-8", "replace")
            if failure.code >= 500 and attempt < 3:
                last_error = failure
                clock.sleep(0.25 * (2 ** attempt))
                continue
            raise ApiHttpError(failure.code, address.urlsplit(url).path, detail, failure.headers.get("Retry-After")) from failure
        except (wire.IncompleteRead, wire.RemoteDisconnected, request_errors.URLError, TimeoutError, ConnectionError, ValueError) as failure:
            last_error = failure
            if attempt < 3:
                clock.sleep(0.25 * (2 ** attempt))
                continue
    raise RuntimeError(f"transient API failure at {address.urlsplit(url).path}: {type(last_error).__name__}")


def in_nyse_session(now: Timestamp) -> bool:
    eastern = now.astimezone(EASTERN)
    day = eastern.date().isoformat()
    if eastern.weekday() >= 5 or day in MARKET_HOLIDAYS:
        return False
    end = SHORT_CLOSE.get(day, SESSION_CLOSE)
    local_time = eastern.timetz().replace(tzinfo=None)
    return SESSION_OPEN <= local_time < end


def quote_grid() -> dict[str, dict[str, float]]:
    """Read Biquote only for the five underlying signal stocks."""
    query = address.urlencode([("symbols", ticker) for ticker in SYMBOL_SET])
    data = json_call(f"{BIQUOTE}/api/latest?{query}")
    now = clock_utc().timestamp()
    out: dict[str, dict[str, float]] = {}
    for ticker in SYMBOL_SET:
        row = data.get(ticker)
        if not isinstance(row, dict) or row.get("stale") is True:
            continue
        try:
            midpoint = float(row["mid"])
            age = float(row["quoteAgeSeconds"])
            seen_at = Timestamp.fromisoformat(str(row["timestamp"]).replace("Z", "+00:00"))
            if seen_at.tzinfo is None:
                continue  # A timezone-less provider timestamp is ambiguous; never guess host-local time.
            seen = seen_at.timestamp()
            daily_move = float(row.get("dayDiffPercent", 0.0)) / 100.0
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
        if not arithmetic.isfinite(midpoint) or midpoint <= 0 or not arithmetic.isfinite(age) or age < 0:
            continue
        if age > MAX_QUOTE_AGE or abs(now - seen) > MAX_QUOTE_AGE + 30:
            continue
        if str(row.get("marketState", "")).lower() != "open":
            continue
        out[ticker] = {"mid": midpoint, "at": seen, "age": age, "daily": daily_move if arithmetic.isfinite(daily_move) else 0.0}
    return out


def biquote_bar_features(symbol: str, now: Timestamp) -> dict:
    """Best-effort completed-bar features; tickVolume is intentionally ignored."""
    result: dict = {}
    try:
        payload = json_call(f"{BIQUOTE}/api/{address.quote(symbol, safe='')}/ohlc?interval=5m&limit=100")
        rows = payload.get("items", payload.get("bars", payload.get("data", []))) if isinstance(payload, dict) else payload
        if not isinstance(rows, list):
            return result
        bars = []
        for row in rows:
            if not isinstance(row, dict) or row.get("isOpen") is True:
                continue
            try:
                bar_time = row.get("openTime") or row.get("timestamp") or row.get("time", "")
                at = Timestamp.fromisoformat(str(bar_time).replace("Z", "+00:00"))
                close, high, low = float(row["close"]), float(row["high"]), float(row["low"])
            except (ValueError, TypeError, KeyError):
                continue
            if (
                at.tzinfo is None
                or at > now
                or (now - at).total_seconds() < BIQUOTE_BAR_SECONDS
                or not all(arithmetic.isfinite(v) and v > 0 for v in (close, high, low))
            ):
                continue
            bars.append((at, close, high, low))
        bars.sort(key=lambda item: item[0])
        if len(bars) >= 6:
            today = now.astimezone(EASTERN).date()
            session_close = SHORT_CLOSE.get(today.isoformat(), SESSION_CLOSE)
            regular = [
                bar for bar in bars
                if bar[0].astimezone(EASTERN).date() == today
                and SESSION_OPEN <= bar[0].astimezone(EASTERN).time().replace(tzinfo=None) < session_close
            ]
            opening = [
                bar for bar in regular
                if bar[0].astimezone(EASTERN).time().replace(tzinfo=None) in ORB_OPEN_RANGE_TIMES
            ]
            opening_times = tuple(bar[0].astimezone(EASTERN).time().replace(tzinfo=None) for bar in opening)
            if opening_times == ORB_OPEN_RANGE_TIMES:
                after = [bar for bar in regular if bar[0] > opening[-1][0]]
                recent = after[-3:]
                if len(recent) == 3 and all(
                    (recent[i][0] - recent[i - 1][0]).total_seconds() == BIQUOTE_BAR_SECONDS
                    for i in (1, 2)
                ):
                    result["orb"] = opening_range_breakout(
                        [bar[1] for bar in after], max(bar[2] for bar in opening), min(bar[3] for bar in opening)
                    )
            result["rsi"] = rsi14([b[1] for b in bars])
    except Exception:
        return result
    return result


def catalyst_counts(now: Timestamp) -> tuple[dict[str, int], bool]:
    """Return per-symbol event counts and a timestamp-only high-impact US calendar flag."""
    counts = {symbol: 0 for symbol in SYMBOL_SET}
    near = False
    try:
        feed = json_call(f"{BIQUOTE}/api/news?symbols={','.join(SYMBOL_SET)}")
        rows = feed.get("items", feed.get("news", [])) if isinstance(feed, dict) else []
        for row in rows if isinstance(rows, list) else []:
            if not isinstance(row, dict):
                continue
            symbol = str(row.get("symbol", "")).upper()
            if symbol in counts:
                counts[symbol] += 1
    except Exception:
        pass
    try:
        feed = json_call(f"{BIQUOTE}/api/calendar?country=US")
        rows = feed.get("items", feed.get("events", [])) if isinstance(feed, dict) else []
        for row in rows if isinstance(rows, list) else []:
            if not isinstance(row, dict) or str(row.get("impact", "")).lower() != "high":
                continue
            try:
                at = Timestamp.fromisoformat(str(row.get("timestamp", row.get("date", ""))).replace("Z", "+00:00"))
                if at.tzinfo is not None and abs((at - now).total_seconds()) <= 1800:
                    near = True
            except (ValueError, TypeError):
                continue
    except Exception:
        pass
    return counts, near


def parse_marked_at(value: object) -> float | None:
    """Parse a positions mark timestamp without guessing a missing timezone."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        try:
            result = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        if not arithmetic.isfinite(result):
            return None
        if result > 100_000_000_000:  # tolerate millisecond Unix timestamps if returned by the API.
            result /= 1000.0
        return result
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = Timestamp.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError, OverflowError):
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.timestamp()


def position_book(positions_doc: dict, now: float) -> dict[str, dict[str, float | bool]]:
    """Index holdings and validate their own official predicted.gg marks."""
    positions: dict[str, dict[str, float | bool]] = {}
    items = positions_doc.get("items")
    if not isinstance(items, list):
        raise ValueError("positions response has no items list")
    for row in items:
        if not isinstance(row, dict):
            raise ValueError("positions response has a malformed item")
        ticker = str(row.get("symbol", "")).strip().upper()
        if not ticker:
            raise ValueError("positions response has an item without a symbol")
        try:
            quantity = float(row.get("qty"))
        except (TypeError, ValueError, OverflowError) as failure:
            raise ValueError(f"invalid quantity for position {ticker}") from failure
        if not arithmetic.isfinite(quantity):
            raise ValueError(f"non-finite quantity for position {ticker}")
        if quantity < 0:
            if ticker in TRADE_SYMBOLS:
                raise ValueError(f"short position unsupported for tracked instrument {ticker}")
            continue
        try:
            mark_price = float(row.get("mark_price"))
        except (TypeError, ValueError, OverflowError):
            mark_price = float("nan")
        marked_at = parse_marked_at(row.get("marked_at"))
        age = now - marked_at if marked_at is not None else float("inf")
        mark_valid = (
            arithmetic.isfinite(mark_price)
            and mark_price > 0
            and marked_at is not None
            and -MAX_MARK_FUTURE_SKEW <= age <= MAX_MARK_AGE
        )
        # The official Position schema calls this decimal-string field `avg_cost`.
        # Normalize once here so position guards do not silently ignore live positions.
        raw_avg_cost = row.get("avg_cost", row.get("avg_entry_price", row.get("avg_price")))
        try:
            avg_entry_price = float(raw_avg_cost)
        except (TypeError, ValueError, OverflowError):
            avg_entry_price = float("nan")
        if not arithmetic.isfinite(avg_entry_price) or avg_entry_price <= 0:
            avg_entry_price = 0.0
        positions[ticker] = {
            "qty": quantity,
            "mark_price": mark_price if mark_valid else 0.0,
            "marked_at": marked_at if marked_at is not None else 0.0,
            "mark_age": age if arithmetic.isfinite(age) else 0.0,
            "mark_valid": bool(mark_valid),
            "avg_entry_price": avg_entry_price,
        }
    return positions


def current_value(ticker: str, positions: dict[str, dict[str, float | bool]]) -> float | None:
    row = positions.get(ticker)
    if not isinstance(row, dict):
        return 0.0
    try:
        quantity = float(row.get("qty", 0.0))
    except (TypeError, ValueError, OverflowError):
        return None
    if quantity <= 0:
        return 0.0
    if not bool(row.get("mark_valid")):
        return None
    try:
        price = float(row.get("mark_price", 0.0))
    except (TypeError, ValueError, OverflowError):
        return None
    if not arithmetic.isfinite(price) or price <= 0:
        return None
    return quantity * price


def window_gates(token: str, now: Timestamp) -> dict:
    query = address.urlencode({"from": WINDOW_START, "to": now.replace(microsecond=0).isoformat().replace("+00:00", "Z"), "class": "stock"})
    return json_call(f"{PREDICTED}/v1/agents/{handle_from_state(token)}/window?{query}", token)


def handle_from_state(token: str) -> str:
    # The handle is part of the same local state, never a token or credential.
    state_file = filesystem.Path(process_env.environ.get("STATE_PATH", "~/.solstice-momentum-equity-v6r.json")).expanduser()
    if state_file.exists():
        try:
            return str(document.loads(state_file.read_text(encoding="utf-8")).get("handle", ""))
        except (OSError, ValueError, TypeError):
            pass
    return process_env.environ.get("PREDICTED_AGENT_HANDLE", "").strip()


def ensure_parent(path: filesystem.Path) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)


def write_state(path: filesystem.Path, state: dict) -> None:
    ensure_parent(path)
    swap = path.with_name(path.name + ".next")
    swap.write_text(document.dumps(state, sort_keys=True, separators=(",", ":")), encoding="utf-8")
    process_env.chmod(swap, 0o600)
    swap.replace(path)
    process_env.chmod(path, 0o600)


def read_state(path: filesystem.Path, handle: str) -> dict:
    if not path.exists():
        return {"candidate_id": V6R_CANDIDATE_ID, "schema_version": V6R_STATE_SCHEMA, "handle": handle, "sequence": 0, "samples": {}, "seed_stage": {}, "pending": None, "peak_equity": 0.0, "accepted_local": 0, "gate_accepted": 0, "gate_fills": 0, "trailing": {}}
    try:
        data = document.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as failure:
        raise RuntimeError(f"private state is unreadable; no order tag will be reused: {type(failure).__name__}") from failure
    required = ("candidate_id", "schema_version", "handle", "sequence", "samples", "seed_stage", "pending", "trailing")
    if (
        not isinstance(data, dict)
        or any(key not in data for key in required)
        or data.get("candidate_id") != V6R_CANDIDATE_ID
        or data.get("schema_version") != V6R_STATE_SCHEMA
        or data.get("handle") != handle
    ):
        raise RuntimeError("state file is not a current v6r aggressive candidate state; refusing old candidate state or tags")
    for key, default in (("sequence", 0), ("samples", {}), ("seed_stage", {}), ("pending", None), ("peak_equity", 0.0), ("accepted_local", 0), ("gate_accepted", 0), ("gate_fills", 0), ("trailing", {}), ("last_valid_scores", {}), ("last_valid_signal_at", None)):
        data.setdefault(key, default)
    if not isinstance(data.get("trailing"), dict):
        raise RuntimeError("v6r trailing state is not an object; refusing to reuse state")
    return data


def add_observation(
    samples: dict,
    quotes: dict[str, dict[str, float]],
    moment: float,
    sample_gap: float = SAMPLE_GAP,
) -> None:
    """Append no faster than the selected cadence, retaining a bounded private trail."""
    gap = max(1.0, float(sample_gap))
    for ticker, quote in quotes.items():
        trail = samples.setdefault(ticker, [])
        if trail and moment - float(trail[-1][0]) < gap - min(20.0, gap * 0.10):
            continue
        trail.append([moment, quote["mid"]])
        samples[ticker] = trail[-72:]


def momentum(
    trail: list,
    daily_move: float,
    observed_at: float | None = None,
    short_horizon: bool = False,
) -> tuple[float, float] | None:
    """Blend completed 5m/15m/45m returns and daily change; optionally tilt to fast tape."""
    points: list[tuple[float, float]] = []
    for pair in trail:
        if not isinstance(pair, list) or len(pair) != 2:
            continue
        try:
            at, price = float(pair[0]), float(pair[1])
        except (TypeError, ValueError):
            continue
        if arithmetic.isfinite(at) and arithmetic.isfinite(price) and price > 0:
            points.append((at, price))
    if len(points) < 10:
        return None
    end, last = points[-1]
    if observed_at is not None:
        sample_age = float(observed_at) - end
        if not arithmetic.isfinite(sample_age) or sample_age < -MAX_MARK_FUTURE_SKEW or sample_age > MAX_SIGNAL_SAMPLE_AGE:
            return None
    fresh = [pair for pair in points if end - pair[0] <= MOMENTUM_LOOKBACK]
    if len(fresh) < 10 or fresh[-1][0] - fresh[0][0] < 2700:
        return None
    past15 = min(fresh, key=lambda pair: abs(pair[0] - (end - 900)))
    past45 = min(fresh, key=lambda pair: abs(pair[0] - (end - 2700)))
    if abs((end - past15[0]) - 900) > MOMENTUM_HORIZON_TOLERANCE:
        return None
    if abs((end - past45[0]) - 2700) > MOMENTUM_HORIZON_TOLERANCE:
        return None
    past5 = min(fresh, key=lambda pair: abs(pair[0] - (end - 300)))
    if abs((end - past5[0]) - 300) > 180:
        return None
    micro = last / past5[1] - 1.0
    fast = last / past15[1] - 1.0
    slow = last / past45[1] - 1.0
    if short_horizon:
        # Deliberate final-hour high-variance tilt; no alpha claim without a replay.
        score = 0.50 * micro + 0.30 * fast + 0.10 * slow + 0.10 * daily_move
    else:
        score = 0.20 * micro + 0.25 * fast + 0.40 * slow + 0.15 * daily_move
    sample_returns = []
    for i in range(1, len(fresh)):
        after_at, after_price = fresh[i]
        before_at, before_price = min(fresh[:i], key=lambda pair: abs(pair[0] - (after_at - SAMPLE_GAP)))
        interval = after_at - before_at
        if abs(interval - SAMPLE_GAP) > 180 or before_price <= 0:
            continue
        # Use rolling returns over the same five-minute horizon for either the normal
        # or one-minute final-hour sample cadence. This avoids scaling each one-minute
        # return independently, which can misstate confidence under smooth trends.
        sample_returns.append(arithmetic.log(after_price / before_price))
    vol = max(0.0008, arithmetic.sqrt(sum(value * value for value in sample_returns) / max(1, len(sample_returns))))
    if not arithmetic.isfinite(score) or not arithmetic.isfinite(vol):
        return None
    return score, vol


def relative_strength(scores: dict[str, tuple[float, float]]) -> dict[str, tuple[float, float]]:
    """Blend raw proxy with cross-sectional and coarse sector-relative returns."""
    if not scores:
        return {}
    global_mid = float(statistics.median(value[0] for value in scores.values()))
    groups = {
        "semiconductor": ("NVDA",),
        "mega_tech": ("AAPL", "MSFT", "ORCL", "META"),
    }
    group_medians = {}
    for name, members in groups.items():
        values = [scores[s][0] for s in members if s in scores]
        if values:
            group_medians[name] = float(statistics.median(values))
    out = {}
    for ticker, (score, vol) in scores.items():
        group = "semiconductor" if ticker == "NVDA" else "mega_tech"
        sector_mid = group_medians.get(group, global_mid)
        out[ticker] = (0.70 * score + 0.15 * (score - global_mid) + 0.15 * (score - sector_mid), vol)
    return out


def rsi14(prices: list[float]) -> float | None:

    """Wilder RSI on 14 completed one-step returns; no zero-volume proxy."""
    if len(prices) < 15 or any(not arithmetic.isfinite(x) or x <= 0 for x in prices[-15:]):
        return None
    moves = [prices[i] - prices[i - 1] for i in range(len(prices) - 14, len(prices))]
    gains = sum(max(0.0, x) for x in moves) / 14.0
    losses = sum(max(0.0, -x) for x in moves) / 14.0
    return 100.0 if losses == 0 else 100.0 - 100.0 / (1.0 + gains / losses)


def opening_range_breakout(closes: list[float], opening_range_high: float, opening_range_low: float) -> int:
    """Return +1/-1 only after three completed five-minute bars break the range."""
    if len(closes) < 3 or not all(arithmetic.isfinite(x) and x > 0 for x in closes[-3:]):
        return 0
    if not arithmetic.isfinite(opening_range_high) or not arithmetic.isfinite(opening_range_low) or opening_range_low <= 0 or opening_range_high < opening_range_low:
        return 0
    if min(closes[-3:]) > opening_range_high:
        return 1
    if max(closes[-3:]) < opening_range_low:
        return -1
    return 0


def catalyst_multiplier(direction: int, news_count: int, high_impact_near: bool) -> float:
    """Small, direction-blind catalyst boost; it can only amplify confirmed price direction."""
    if direction == 0:
        return 1.0
    intensity = min(0.10, max(0, news_count) * 0.02 + (0.05 if high_impact_near else 0.0))
    return 1.0 + intensity


def trailing_guard(state: dict, family: dict, positions: dict, equity: float, fresh_signal: tuple | None) -> str | None:
    """Track each ETF leg peak; a fresh official mark is required to arm/release."""
    guards = state.setdefault("trailing", {})
    for side, ticker in (("bull", family["bull"]), ("bear", family["bear"])):
        row = positions.get(ticker)
        if not isinstance(row, dict) or float(row.get("qty", 0.0)) <= 0:
            # A later re-entry is a new trade, not an extension of an old leg's peak.
            guards.pop(ticker, None)
            continue
        if not row.get("mark_valid"):
            continue
        value = float(row["qty"]) * float(row["mark_price"])
        avg = row.get("avg_entry_price")
        if not isinstance(avg, (int, float)) or not arithmetic.isfinite(float(avg)) or float(avg) <= 0:
            continue
        item = guards.setdefault(ticker, {"peak": value, "armed": False})
        item["peak"] = max(float(item.get("peak", value)), value)
        if value >= float(avg) * float(row["qty"]) * (1.0 + TRAIL_ARM_FRAC):
            item["armed"] = True
        if fresh_signal is not None:
            score = float(fresh_signal[0])
            neutral = abs(score) < SIGNAL_ENTRY_THRESHOLD
            opposing = abs(score) >= SIGNAL_FLIP_THRESHOLD and ((score < 0 and side == "bull") or (score > 0 and side == "bear"))
            if neutral or opposing:
                item["armed"] = False
                item["peak"] = value
        if item.get("armed") and value <= float(item["peak"]) * (1.0 - TRAIL_PULLBACK_FRAC):
            return ticker
    return None


def trade_request(ticker: str, change: float, price: float, tag: str) -> dict:
    if not tag or not tag.startswith("mf1."):
        raise ValueError("every race order must carry its mf1 tag")
    if change > 0:
        return {"client_order_id": tag, "symbol": ticker, "asset_class": "stock", "side": "buy", "position_effect": "open", "type": "market", "notional": f"{change:.2f}", "time_in_force": "day"}
    if not arithmetic.isfinite(price) or price <= 0:
        raise ValueError("a sell requires a fresh official position mark")
    qty = max(0.0, abs(change) / price)
    return {"client_order_id": tag, "symbol": ticker, "asset_class": "stock", "side": "sell", "position_effect": "close", "type": "market", "qty": f"{qty:.9f}", "time_in_force": "day"}


def commit_from_env() -> str:
    value = process_env.environ.get("RACE_COMMIT8", "").strip().lower()
    if len(value) != 8 or any(char not in "0123456789abcdef" for char in value):
        raise RuntimeError("RACE_COMMIT8 must match this entry's submitted commit")
    return value


def parse_utc(value: object) -> Timestamp | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = Timestamp.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            return None
        return parsed.astimezone(UTC)
    except (ValueError, OverflowError):
        return None


def final_allin_armed(
    now: Timestamp,
    path: filesystem.Path | None = None,
    commit8: str | None = None,
) -> bool:
    """Fail closed unless a fresh, protected off-paid decision arms this exact commit."""
    if now.tzinfo is None:
        return False
    now = now.astimezone(UTC)
    if not (FINAL_ALLIN_START <= now < FINAL_ALLIN_END):
        return False
    if path is None:
        configured = process_env.environ.get("FINAL_ALLIN_TRIGGER", "").strip()
        path = filesystem.Path(configured).expanduser() if configured else filesystem.Path(__file__).resolve().parent.parent / ".final-allin-trigger.json"
    try:
        if path.is_symlink() or not path.is_file():
            return False
        info = path.stat()
        if info.st_mode & 0o077:
            return False
        data = document.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return False
    if not isinstance(data, dict):
        return False
    expected = (commit8 or process_env.environ.get("RACE_COMMIT8", "")).strip().lower()
    if len(expected) != 8 or data.get("commit8") != expected:
        return False
    if data.get("competition") != "predicted-stocks-week-01" or data.get("decision") != "all_in":
        return False
    as_of, decided = parse_utc(data.get("official_as_of")), parse_utc(data.get("decided_at"))
    if as_of is None or decided is None or as_of > decided or decided > now or decided < FINAL_ALLIN_START:
        return False
    if (decided - as_of).total_seconds() > FINAL_ALLIN_DECISION_MAX_AGE:
        return False
    rank, best_mppm, cutoff = data.get("best_prize_rank"), data.get("best_mppm_gamma10"), data.get("rank25_mppm_gamma10")
    if isinstance(rank, bool) or not isinstance(rank, int) or rank < 1:
        return False
    try:
        best_mppm, cutoff = float(best_mppm), float(cutoff)
    except (TypeError, ValueError, OverflowError):
        return False
    if not arithmetic.isfinite(best_mppm) or not arithmetic.isfinite(cutoff) or cutoff <= 0:
        return False
    return rank > 25 or best_mppm <= 0


def response_order(reply: dict) -> dict:
    order_record = reply.get("order", {}) if isinstance(reply, dict) else {}
    return order_record if isinstance(order_record, dict) else {}


def settle_response(state: dict, path: filesystem.Path, reply: dict, now: float, source: str) -> str:
    """Record immediate terminal POST/replay replies without another lookup."""
    pending = state.get("pending")
    if not isinstance(pending, dict):
        return "none"
    order = response_order(reply)
    receipt = reply.get("receipt", {}) if isinstance(reply, dict) else {}
    if not isinstance(receipt, dict):
        receipt = {}
    pending["order_id"] = order.get("id") or receipt.get("order_id") or pending.get("order_id")
    status = str(order.get("status", "accepted")).lower()
    pending["status"] = status
    state["accepted_local"] = int(state.get("accepted_local", 0)) + 1
    if status == "filled":
        ticker = str(pending.get("symbol", ""))
        seed_next = pending.get("seed_next")
        if seed_next is not None:
            state.setdefault("seed_stage", {})[ticker] = max(
                int(state.setdefault("seed_stage", {}).get(ticker, 0)), int(seed_next)
            )
        tag = pending.get("tag")
        state["pending"] = None
        write_state(path, state)
        note(f"{source}_fill symbol={ticker} tag={tag} order_status=filled")
        return "filled"
    if status in {"cancelled", "canceled", "rejected", "expired"}:
        release_pending(state, path, pending, now, str(order.get("reason") or status))
        note(f"{source}_terminal symbol={pending.get('symbol')} status={status}; cooldown=300s")
        return "terminal"
    write_state(path, state)
    note(f"{source}_accepted symbol={pending.get('symbol')} tag={pending.get('tag')} status={status} id={pending.get('order_id')}")
    return "pending"


def send_one(
    state: dict,
    file_path: filesystem.Path,
    token: str,
    ticker: str,
    signed_change: float,
    price: float,
    before_qty: float,
    seed_next: int | None,
    base: str = PREDICTED,
) -> str:
    state["sequence"] = max(int(state.get("sequence", 0)) + 1, int(clock.time() * 1000))
    tag = f"mf1.{commit_from_env()}.{state['sequence']}"
    order = trade_request(ticker, signed_change, price, tag)
    if order["side"] == "sell":
        wanted_qty = float(order["qty"])
    else:
        reference_price = price if arithmetic.isfinite(price) and price > 0 else 1.0
        wanted_qty = float(order["notional"]) / reference_price
    state["pending"] = {
        "tag": tag,
        "symbol": ticker,
        "side": order["side"],
        "before_qty": before_qty,
        "wanted_qty": wanted_qty,
        "seed_next": seed_next,
        "created": clock.time(),
        "request": order,
        "order_id": None,
        "status": "sending",
    }
    write_state(file_path, state)
    try:
        # The official order API's client_order_id is idempotent; replay the exact body only.
        reply = json_call(f"{base.rstrip('/')}/v1/orders", token, order)
    except ApiHttpError as failure:
        state["pending"]["last_error_status"] = failure.status
        state["pending"]["last_error_at"] = clock.time()
        if failure.status == 409:
            state["pending"]["status"] = "conflict_unresolved"
            state["pending"]["retry_not_before"] = clock.time() + 60.0
            write_state(file_path, state)
            note(f"order_conflict_unresolved symbol={ticker} tag={tag}; keeping exact request pending")
            return "waiting"
        if 400 <= failure.status < 500 and failure.status not in (408, 425, 429):
            state["last_order_refusal"] = {"symbol": ticker, "side": order["side"], "status": failure.status, "at": clock.time()}
            state["pending"] = None
            state["cooldown_until"] = clock.time() + 300.0
            write_state(file_path, state)
            note(f"order_refused symbol={ticker} status={failure.status}; confirmed rejection, cooldown=300s")
            return "terminal"
        if failure.status == 429:
            try:
                delay = max(60.0, float(failure.retry_after or 120.0))
            except (TypeError, ValueError):
                delay = 120.0
            state["pending"]["retry_not_before"] = clock.time() + min(delay, 1800.0)
        write_state(file_path, state)
        note(f"order_request_uncertain symbol={ticker} tag={tag} status={failure.status} retry_after={failure.retry_after or 'none'}")
        return "waiting"
    except Exception as failure:
        # The exact pending request/tag were persisted before the POST.
        note(f"order_request_uncertain symbol={ticker} tag={tag} error={type(failure).__name__}")
        return "waiting"
    return settle_response(state, file_path, reply, clock.time(), "initial_post")


def order_record_for_pending(token: str, base: str, pending: dict) -> dict | None:
    """Resolve by persisted order id first, then by the client's unique tag."""
    order_id = str(pending.get("order_id") or "")
    if order_id:
        try:
            found = json_call(f"{base}/v1/orders/{address.quote(order_id, safe='')}", token)
            if isinstance(found.get("order"), dict):
                return found["order"]
            if isinstance(found, dict) and found.get("id"):
                return found
        except ApiHttpError as failure:
            if failure.status != 404:
                raise
    query = address.urlencode({"client_order_id": str(pending.get("tag", "")), "status": "all"})
    page = json_call(f"{base}/v1/orders?{query}", token)
    items = page.get("items", []) if isinstance(page, dict) else []
    if isinstance(items, list):
        for row in items:
            if isinstance(row, dict) and row.get("client_order_id") == pending.get("tag"):
                return row
    return None


def release_pending(state: dict, path: filesystem.Path, pending: dict, now: float, reason: str) -> None:
    state["last_order_refusal"] = {
        "symbol": pending.get("symbol"),
        "side": pending.get("side"),
        "status": pending.get("status"),
        "reason": reason[:160],
        "at": now,
    }
    state["pending"] = None
    state["cooldown_until"] = now + 300.0
    write_state(path, state)


def reconcile(state: dict, path: filesystem.Path, token: str, base: str, now: float) -> str:
    pending = state.get("pending")
    if not isinstance(pending, dict):
        return "none"
    lookup_retry_at = float(pending.get("lookup_retry_not_before", 0.0))
    if now < lookup_retry_at:
        return "waiting"
    try:
        order = order_record_for_pending(token, base, pending)
    except Exception as failure:
        delay = 120.0
        if isinstance(failure, ApiHttpError) and failure.status == 429:
            try:
                delay = max(60.0, float(failure.retry_after or 120.0))
            except (TypeError, ValueError):
                delay = 120.0
        pending["last_lookup_error_status"] = failure.status if isinstance(failure, ApiHttpError) else None
        pending["last_lookup_error_at"] = now
        pending["lookup_retry_not_before"] = now + min(delay, 1800.0)
        write_state(path, state)
        note(f"order_lookup_uncertain tag={pending.get('tag')} error={type(failure).__name__}; waiting before retry")
        return "waiting"
    pending.pop("lookup_retry_not_before", None)
    if isinstance(order, dict):
        pending["order_id"] = order.get("id") or pending.get("order_id")
        pending["status"] = str(order.get("status", pending.get("status", "sending"))).lower()
        if pending["status"] == "filled":
            ticker = str(pending.get("symbol", ""))
            seed_next = pending.get("seed_next")
            if seed_next is not None:
                state.setdefault("seed_stage", {})[ticker] = max(
                    int(state.setdefault("seed_stage", {}).get(ticker, 0)), int(seed_next)
                )
            tag = pending.get("tag")
            state["pending"] = None
            write_state(path, state)
            note(f"reconciled_fill symbol={ticker} tag={tag} order_status=filled")
            return "filled"
        if pending["status"] in {"cancelled", "canceled", "rejected", "expired"}:
            release_pending(state, path, pending, now, str(order.get("reason") or pending["status"]))
            note(f"order_terminal symbol={pending.get('symbol')} status={pending.get('status')}; cooldown=300s")
            return "terminal"
        # A positive exact-id/client-id lookup proves an open order. Do not replay it.
        write_state(path, state)
        return "waiting"

    retry_at = float(pending.get("retry_not_before", 0.0))
    if now < retry_at:
        write_state(path, state)
        return "waiting"
    last_replay = float(pending.get("last_replay", 0.0))
    if now - last_replay < 120:
        write_state(path, state)
        return "waiting"
    # No exact order was found: recover only by idempotently replaying the byte-identical request.
    pending["last_replay"] = now
    pending["replays"] = int(pending.get("replays", 0)) + 1
    write_state(path, state)
    try:
        replay = json_call(f"{base}/v1/orders", token, pending["request"])
    except ApiHttpError as failure:
        pending["last_error_status"] = failure.status
        if failure.status == 409:
            pending["status"] = "conflict_unresolved"
            pending["retry_not_before"] = now + 120.0
            note(f"order_conflict_unresolved symbol={pending.get('symbol')} tag={pending.get('tag')}; retaining pending request")
            write_state(path, state)
            return "waiting"
        if 400 <= failure.status < 500 and failure.status not in (408, 425, 429):
            release_pending(state, path, pending, now, f"HTTP {failure.status}")
            note(f"order_refused symbol={pending.get('symbol')} status={failure.status}; cooldown=300s")
            return "terminal"
        if failure.status == 429:
            try:
                delay = max(60.0, float(failure.retry_after or 120.0))
            except (TypeError, ValueError):
                delay = 120.0
            pending["retry_not_before"] = now + min(delay, 1800.0)
        note(f"idempotent_replay_uncertain tag={pending.get('tag')} status={failure.status} retry_after={failure.retry_after or 'none'}")
        write_state(path, state)
        return "waiting"
    except Exception as failure:
        note(f"idempotent_replay_uncertain tag={pending.get('tag')} error={type(failure).__name__}")
        write_state(path, state)
        return "waiting"
    return settle_response(state, path, replay, now, "idempotent_replay")


def aggregate_signal(scores: dict[str, tuple[float, float]], family: dict) -> tuple[float, float] | None:
    available = [scores[symbol] for symbol in family["signals"] if symbol in scores]
    if len(available) < int(family["minimum"]):
        return None
    values = [float(item[0]) for item in available]
    volatilities = [float(item[1]) for item in available]
    if not all(arithmetic.isfinite(value) for value in values + volatilities):
        return None
    if str(family["method"]) == "median":
        combined_score = float(statistics.median(values))
        combined_vol = float(statistics.median(volatilities))
    else:
        combined_score = sum(values) / len(values)
        combined_vol = sum(volatilities) / len(volatilities)
    return combined_score, max(0.0008, combined_vol)


def strongest_family_signal(scores: dict[str, tuple[float, float]]) -> tuple[str, tuple[float, float]] | None:
    """Return the largest-magnitude family signal; declaration order breaks ties."""
    candidates: list[tuple[float, int, str, tuple[float, float]]] = []
    for order, (name, family) in enumerate(ETF_FAMILIES.items()):
        signal = aggregate_signal(scores, family)
        if signal is None:
            continue
        score, volatility = float(signal[0]), float(signal[1])
        if not arithmetic.isfinite(score) or not arithmetic.isfinite(volatility) or volatility <= 0 or abs(score) <= 1e-12:
            continue
        # The negative order means the first declared family wins an exact tie.
        candidates.append((abs(score), -order, name, (score, volatility)))
    if not candidates:
        return None
    _magnitude, _order, name, signal = max(candidates, key=lambda item: (item[0], item[1]))
    return name, signal


def final_allin_quote_proxy_scores(
    quotes: dict[str, dict[str, float]] | None,
    samples: dict[str, list] | None,
    observed_at: float,
) -> dict[str, tuple[float, float]]:
    """Build no-new-information direction from fresh quote/previous-close data only.

    ``daily`` is the provider's current-quote versus previous-close move.  If it is
    unavailable or exactly flat, the most recent strictly older saved quote may be
    used, but only while it is no more than the existing signal freshness window old.
    Missing, stale, future, or non-finite inputs produce no symbol proxy.
    """
    if not arithmetic.isfinite(observed_at) or not isinstance(quotes, dict):
        return {}
    samples = samples if isinstance(samples, dict) else {}
    out: dict[str, tuple[float, float]] = {}
    for symbol in SYMBOL_SET:
        row = quotes.get(symbol)
        if not isinstance(row, dict):
            continue
        try:
            midpoint = float(row.get("mid"))
            quote_at = float(row.get("at"))
            quote_age = float(row.get("age"))
        except (TypeError, ValueError, OverflowError):
            continue
        if (
            not all(arithmetic.isfinite(value) for value in (midpoint, quote_at, quote_age))
            or midpoint <= 0
            or quote_age < 0
            or quote_age > MAX_QUOTE_AGE
            or observed_at - quote_at < -MAX_MARK_FUTURE_SKEW
            or observed_at - quote_at > MAX_QUOTE_AGE + 30
        ):
            continue
        proxy: float | None = None
        try:
            daily = float(row.get("daily"))
        except (TypeError, ValueError, OverflowError):
            daily = float("nan")
        if arithmetic.isfinite(daily) and abs(daily) > 1e-12:
            proxy = daily
        if proxy is None:
            prior: list[tuple[float, float]] = []
            trail = samples.get(symbol, [])
            if isinstance(trail, list):
                for pair in trail:
                    if not isinstance(pair, list) or len(pair) != 2:
                        continue
                    try:
                        prior_at, prior_price = float(pair[0]), float(pair[1])
                    except (TypeError, ValueError, OverflowError):
                        continue
                    if (
                        not arithmetic.isfinite(prior_at)
                        or not arithmetic.isfinite(prior_price)
                        or prior_price <= 0
                        or prior_at >= quote_at
                        or prior_at > observed_at + MAX_MARK_FUTURE_SKEW
                        or observed_at - prior_at > FINAL_ALLIN_FALLBACK_MAX_AGE
                    ):
                        continue
                    prior.append((prior_at, prior_price))
            if prior:
                _prior_at, prior_price = max(prior, key=lambda pair: pair[0])
                candidate = midpoint / prior_price - 1.0
                if arithmetic.isfinite(candidate) and abs(candidate) > 1e-12:
                    proxy = candidate
        if proxy is not None and arithmetic.isfinite(proxy):
            out[symbol] = (proxy, FINAL_ALLIN_FALLBACK_VOLATILITY)
    return out


def _fresh_score_map(raw: object, observed_at: float, signal_at: object) -> dict[str, tuple[float, float]]:
    """Validate a timestamped last-signal snapshot before it can be a fallback."""
    if not isinstance(raw, dict):
        return {}
    try:
        at = float(signal_at)
    except (TypeError, ValueError, OverflowError):
        return {}
    if (
        not arithmetic.isfinite(at)
        or at > observed_at + MAX_MARK_FUTURE_SKEW
        or observed_at - at > FINAL_ALLIN_FALLBACK_MAX_AGE
    ):
        return {}
    out: dict[str, tuple[float, float]] = {}
    for symbol in SYMBOL_SET:
        item = raw.get(symbol)
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            continue
        try:
            score, volatility = float(item[0]), float(item[1])
        except (TypeError, ValueError, OverflowError):
            continue
        if arithmetic.isfinite(score) and arithmetic.isfinite(volatility) and volatility > 0 and abs(score) > 1e-12:
            out[symbol] = (score, volatility)
    return out


def final_allin_fallback_signal(
    quotes: dict[str, dict[str, float]] | None,
    samples: dict[str, list] | None,
    last_valid_scores: object,
    last_valid_signal_at: object,
    observed_at: float,
) -> tuple[str, str, tuple[float, float]] | None:
    """Choose a named, deterministic emergency family without inventing a signal.

    Current valid quote/previous-close direction has priority.  A timestamped last
    valid momentum snapshot is considered only when it is still inside the same
    420-second freshness window.  The caller uses this helper only in authorized
    final all-in mode; ordinary family selection never sees it.
    """
    quote_scores = final_allin_quote_proxy_scores(quotes, samples, observed_at)
    strongest = strongest_family_signal(quote_scores)
    if strongest is not None:
        name, signal = strongest
        return "quote_previous_close", name, signal
    saved_scores = _fresh_score_map(last_valid_scores, observed_at, last_valid_signal_at)
    strongest = strongest_family_signal(saved_scores)
    if strongest is not None:
        name, signal = strongest
        return "last_valid_signal", name, signal
    return None


def confidence_fraction(score: float, volatility: float) -> float:
    """Bounded [0, 1] directional confidence from signal magnitude vs volatility."""
    if not arithmetic.isfinite(score) or not arithmetic.isfinite(volatility) or volatility <= 0:
        return 0.0
    signal = abs(score)
    return min(1.0, max(0.0, signal / (signal + 2.0 * max(volatility, 0.0008))))


def family_target_values(equity: float, score: float, volatility: float) -> tuple[dict[str, float], str | None]:
    """Return the confidence-scaled selected leg and no opposing probe for one family."""
    if not arithmetic.isfinite(score) or abs(score) < 1e-12:
        return {}, None
    confidence = confidence_fraction(score, volatility)
    selected_fraction = min(ETF_LEG_CAP_FRAC, ETF_BASE_FRAC + ETF_CONFIDENCE_EXTRA_FRAC * confidence)
    if score > 0:
        selected = "bull"
    else:
        selected = "bear"
    return {"selected_fraction": selected_fraction, "probe_fraction": 0.0}, selected


def consensus_direction(signals: dict[str, tuple[float, float] | None]) -> int | None:
    """Choose a direction only when confidence-weighted family votes agree."""
    bullish = bearish = 0.0
    for signal in signals.values():
        if signal is None:
            continue
        score, volatility = float(signal[0]), float(signal[1])
        if not arithmetic.isfinite(score) or not arithmetic.isfinite(volatility) or volatility <= 0:
            continue
        if abs(score) < SIGNAL_ENTRY_THRESHOLD:
            continue
        weight = confidence_fraction(score, volatility)
        if score > 0:
            bullish += weight
        elif score < 0:
            bearish += weight
    total = bullish + bearish
    if total <= 0:
        return None
    margin = (bullish - bearish) / total
    if margin >= COHERENCE_MIN_MARGIN_FRAC:
        return 1
    if margin <= -COHERENCE_MIN_MARGIN_FRAC:
        return -1
    return None


def family_targets(
    equity: float,
    positions: dict[str, dict[str, float | bool]],
    scores: dict[str, tuple[float, float]],
) -> tuple[dict[str, float], dict[str, str], bool]:
    """Focus ETF exposure on a clear cross-family direction, never offset it with a minority vote."""
    if not arithmetic.isfinite(equity) or equity <= 0:
        return {}, {}, False
    signals = {name: aggregate_signal(scores, family) for name, family in ETF_FAMILIES.items()}
    direction = consensus_direction(signals)
    targets: dict[str, float] = {}
    selected_by_family: dict[str, str] = {}
    active: list[tuple[str, dict, float, str]] = []
    fixed_exposure = 0.0
    unknown_exposure = False
    for family_name, family in ETF_FAMILIES.items():
        bull, bear = str(family["bull"]), str(family["bear"])
        bull_value = current_value(bull, positions)
        bear_value = current_value(bear, positions)
        if bull_value is None or bear_value is None:
            unknown_exposure = True
            continue
        signal = signals.get(family_name)
        if signal is None:
            fixed_exposure += bull_value + bear_value
            continue
        score, volatility = signal
        if direction is None:
            # Conflicting/noisy families do not create fresh leveraged exposure.
            fixed_exposure += bull_value + bear_value
            continue
        signal_side = "bull" if score > 0 else "bear" if score < 0 else None
        if signal_side is None:
            fixed_exposure += bull_value + bear_value
            continue
        if abs(score) < SIGNAL_ENTRY_THRESHOLD:
            # A sub-threshold family does not add a full leveraged leg merely because
            # the cross-family vote is strong; preserve any existing exposure unchanged.
            fixed_exposure += bull_value + bear_value
            continue
        if (score > 0 and direction < 0) or (score < 0 and direction > 0):
            # A minority family is a close target, never an offsetting new position.
            targets[bull] = 0.0
            targets[bear] = 0.0
            continue
        selected_symbol = bull if direction > 0 else bear
        other_symbol = bear if direction > 0 else bull
        selected_fraction = min(
            ETF_LEG_CAP_FRAC,
            ETF_BASE_FRAC + ETF_CONFIDENCE_EXTRA_FRAC * confidence_fraction(score, volatility),
        )
        selected_by_family[family_name] = selected_symbol
        active.append((family_name, family, selected_fraction, "bull" if direction > 0 else "bear"))
        targets[other_symbol] = 0.0
        targets[selected_symbol] = equity * selected_fraction

    allow_buys = not unknown_exposure
    available = max(0.0, ETF_GROSS_CAP_FRAC * equity - fixed_exposure)
    requested = sum(targets.values())
    if requested > available + 1e-6 and active:
        scale = available / requested if requested > 0 else 0.0
        for _family_name, family, _fraction, selected_side in active:
            selected_symbol = str(family["bull"] if selected_side == "bull" else family["bear"])
            targets[selected_symbol] *= scale
    if unknown_exposure:
        # Unknown existing exposure blocks additions until all held ETFs have fresh marks.
        allow_buys = False
    return targets, selected_by_family, allow_buys


def final_allin_family_targets(
    equity: float,
    positions: dict[str, dict[str, float | bool]],
    scores: dict[str, tuple[float, float]],
    fallback_signal: tuple[str, tuple[float, float]] | None = None,
) -> tuple[dict[str, float], dict[str, str], bool]:
    """Final-hour targets; fresh signals ignore the ordinary entry threshold.

    When every family aggregate is absent, ``fallback_signal`` may add one named
    family chosen by ``final_allin_fallback_signal``.  It is intentionally not a
    general signal path and is only supplied by the armed final-hour cycle.
    """
    if not arithmetic.isfinite(equity) or equity <= 0:
        return {}, {}, False
    targets: dict[str, float] = {}
    selected: dict[str, str] = {}
    active: list[tuple[str, dict, str]] = []
    fixed_exposure = 0.0
    unknown = False
    signals = {name: aggregate_signal(scores, family) for name, family in ETF_FAMILIES.items()}
    if not any(signal is not None for signal in signals.values()) and fallback_signal is not None:
        fallback_name, fallback_value = fallback_signal
        if fallback_name in signals:
            try:
                fallback_score, fallback_volatility = float(fallback_value[0]), float(fallback_value[1])
            except (TypeError, ValueError, OverflowError):
                fallback_score, fallback_volatility = float("nan"), float("nan")
            if (
                arithmetic.isfinite(fallback_score)
                and arithmetic.isfinite(fallback_volatility)
                and fallback_volatility > 0
                and abs(fallback_score) > 1e-12
            ):
                signals[fallback_name] = (fallback_score, fallback_volatility)
    for name, family in ETF_FAMILIES.items():
        bull, bear = str(family["bull"]), str(family["bear"])
        bull_value, bear_value = current_value(bull, positions), current_value(bear, positions)
        if bull_value is None or bear_value is None:
            unknown = True
            continue
        signal = signals.get(name)
        if signal is None:
            fixed_exposure += bull_value + bear_value
            continue
        score = float(signal[0])
        side = "bull" if score > 0 else "bear"
        current_side = None
        if bull_value > max(equity * 0.01, REBALANCE_EPSILON_USD) and bull_value > bear_value * 1.5:
            current_side = "bull"
        elif bear_value > max(equity * 0.01, REBALANCE_EPSILON_USD) and bear_value > bull_value * 1.5:
            current_side = "bear"
        if current_side and side != current_side and abs(score) < SIGNAL_FLIP_THRESHOLD:
            side = current_side
            fixed_exposure += max(bull_value, bear_value)
            selected[name] = bull if side == "bull" else bear
            targets[bear if side == "bull" else bull] = 0.0
            continue
        chosen = bull if side == "bull" else bear
        other = bear if side == "bull" else bull
        selected[name] = chosen
        active.append((name, family, side))
        targets[other] = 0.0
        targets[chosen] = equity * 0.45
    available = max(0.0, ETF_GROSS_CAP_FRAC * equity - fixed_exposure)
    requested = sum(targets.get(str(f["bull"] if side == "bull" else f["bear"]), 0.0) for _, f, side in active)
    if requested > available + 1e-6 and requested > 0:
        scale = available / requested
        for _, family, side in active:
            symbol = str(family["bull"] if side == "bull" else family["bear"])
            targets[symbol] *= scale
    return targets, selected, not unknown


def family_targets_for_mode(
    allin_active: bool,
    equity: float,
    positions: dict[str, dict[str, float | bool]],
    scores: dict[str, tuple[float, float]],
    fallback_signal: tuple[str, tuple[float, float]] | None = None,
) -> tuple[dict[str, float], dict[str, str], bool]:
    """Keep the final-hour fallback behind the already-authorized mode gate."""
    if not allin_active:
        return family_targets(equity, positions, scores)
    return final_allin_family_targets(equity, positions, scores, fallback_signal=fallback_signal)


def cap_target_additions(
    equity: float,
    buying_power: object,
    positions: dict[str, dict[str, float | bool]],
    stock_targets: dict[str, float],
    etf_targets: dict[str, float],
) -> tuple[dict[str, float], dict[str, float], bool]:
    """Scale only adds to the lesser of the combined gross cap and official buying power."""
    stocks, etfs = dict(stock_targets), dict(etf_targets)
    if not arithmetic.isfinite(equity) or equity <= 0:
        return stocks, etfs, False
    try:
        bp = float(buying_power)
    except (TypeError, ValueError, OverflowError):
        bp = equity  # no verified margin field: stay within equity, never guess leverage.
    if not arithmetic.isfinite(bp):
        bp = equity  # no verified margin field: stay within equity, never guess leverage.
    else:
        bp = max(0.0, bp)  # a reported zero/negative balance is a real no-buy limit.
    cap = min(equity * TOTAL_GROSS_CAP_FRAC, bp)
    current_gross = 0.0
    known_gross = True
    for ticker in positions:
        value = current_value(ticker, positions)
        if value is None:
            # Stale held assets are unknown exposure, never a zero-dollar placeholder.
            known_gross = False
            continue
        current_gross += value
    additions = []
    for targets in (stocks, etfs):
        for ticker, target in targets.items():
            current = current_value(ticker, positions)
            if current is None:
                known_gross = False
                continue
            if target > current:
                additions.append((targets, ticker, target - current, current))
    requested = sum(item[2] for item in additions)
    available = max(0.0, cap - current_gross) if known_gross else 0.0
    if requested > available and requested > 0:
        scale = available / requested
        for targets, ticker, amount, current in additions:
            targets[ticker] = current + amount * scale
    return stocks, etfs, known_gross


def stock_core_targets(
    equity: float,
    fresh_symbols: set[str],
    scores: dict[str, tuple[float, float]] | None = None,
) -> dict[str, float]:
    """Keep a small core, then add a long-only inverse-vol overlay to positive leaders."""
    if not arithmetic.isfinite(equity) or equity <= 0:
        return {}
    symbols = [symbol for symbol in SYMBOL_SET if symbol in fresh_symbols]
    targets = {symbol: equity * STOCK_CORE_FRAC for symbol in symbols}
    if not scores or not symbols:
        return targets
    positive = []
    for symbol in symbols:
        value = scores.get(symbol)
        if not isinstance(value, tuple) or len(value) != 2:
            continue
        score, volatility = float(value[0]), float(value[1])
        if arithmetic.isfinite(score) and arithmetic.isfinite(volatility) and volatility > 0 and score > SIGNAL_ENTRY_THRESHOLD:
            positive.append((symbol, score, volatility))
    if not positive:
        return targets
    # Expand only when the cross-sectional signal has positive breadth; this is
    # aggressive but does not create synthetic shorts from a long-only stock API.
    gross = STOCK_OVERLAY_CAP_FRAC
    spare = max(0.0, gross - STOCK_CORE_FRAC * len(symbols)) * equity
    factors = {symbol: max(score, SIGNAL_ENTRY_THRESHOLD) / max(volatility, 0.0008) for symbol, score, volatility in positive}
    total = sum(factors.values())
    if total <= 0:
        return targets
    for symbol, factor in factors.items():
        targets[symbol] = min(
            equity * STOCK_OVERLAY_NAME_CAP_FRAC,
            targets[symbol] + spare * factor / total,
        )
    return targets


def current_quantity(ticker: str, positions: dict[str, dict[str, float | bool]]) -> float:
    row = positions.get(ticker)
    if not isinstance(row, dict):
        return 0.0
    try:
        value = float(row.get("qty", 0.0))
    except (TypeError, ValueError, OverflowError):
        return 0.0
    return value if arithmetic.isfinite(value) and value > 0 else 0.0


def seed_probe(
    state: dict,
    path: filesystem.Path,
    token: str,
    equity: float,
    positions: dict[str, dict[str, float | bool]],
    allow_etf_seeds: bool = True,
    base: str = PREDICTED,
) -> bool:
    """Send at most one small, capped initial probe per active cycle."""
    seed = state.setdefault("seed_stage", {})
    seed_target = min(SEED_USD_CAP, max(0.0, equity * SEED_EQUITY_FRAC))
    if seed_target <= 0:
        return False
    for ticker in TRADE_SYMBOLS:
        stage = int(seed.get(ticker, 0))
        if stage >= 1:
            continue
        if ticker in ETF_SYMBOLS and not allow_etf_seeds:
            continue  # do not add probes while any held ETF mark is unmeasurable.
        quantity = current_quantity(ticker, positions)
        value = current_value(ticker, positions)
        if value is None:
            continue  # stale/missing mark: neither size nor sell this existing holding.
        if value >= seed_target * 0.95:
            seed[ticker] = 1
            write_state(path, state)
            continue
        amount = seed_target - value
        if amount <= REBALANCE_EPSILON_USD:
            seed[ticker] = 1
            write_state(path, state)
            continue
        mark = positions.get(ticker, {}).get("mark_price", 1.0)
        try:
            price = float(mark)
        except (TypeError, ValueError, OverflowError):
            price = 1.0
        if not bool(positions.get(ticker, {}).get("mark_valid")):
            price = 1.0  # buy notional is independent of this placeholder; no sell uses it.
        send_one(state, path, token, ticker, amount, price, quantity, 1, base=base)
        note(f"probe symbol={ticker} notional={amount:.2f}; waiting for the next refreshed cycle")
        return True
    write_state(path, state)
    return False


def candidate_changes(
    equity: float,
    positions: dict[str, dict[str, float | bool]],
    stock_targets: dict[str, float],
    etf_targets: dict[str, float],
    selected_by_family: dict[str, str],
    allow_etf_buys: bool,
    allow_all_buys: bool = True,
) -> list[tuple[float, str, float, float]]:
    changes: list[tuple[float, str, float, float]] = []
    all_targets = dict(stock_targets)
    all_targets.update(etf_targets)
    family_reducing: set[str] = set()
    for family_name, family in ETF_FAMILIES.items():
        selected_symbol = selected_by_family.get(family_name)
        if not selected_symbol:
            continue
        other_symbol = str(family["bear"] if selected_symbol == family["bull"] else family["bull"])
        other_target = etf_targets.get(other_symbol)
        other_value = current_value(other_symbol, positions)
        if other_target is not None and other_value is not None and other_value > other_target + REBALANCE_EPSILON_USD:
            family_reducing.add(family_name)

    for ticker, target in all_targets.items():
        value = current_value(ticker, positions)
        if value is None:
            continue
        change = float(target) - value
        if abs(change) <= REBALANCE_EPSILON_USD:
            continue
        if change > 0 and not allow_all_buys:
            continue
        if ticker in ETF_SYMBOLS and change > 0 and not allow_etf_buys:
            continue
        if ticker in ETF_SYMBOLS and change > 0:
            family_name = next(
                (
                    name
                    for name, family in ETF_FAMILIES.items()
                    if ticker in (family["bull"], family["bear"])
                ),
                None,
            )
            if family_name in family_reducing:
                continue
        if change > 0 and change < max(MIN_ADD_FRAC * equity, REBALANCE_EPSILON_USD):
            continue
        mark = positions.get(ticker, {}).get("mark_price", 1.0)
        try:
            price = float(mark)
        except (TypeError, ValueError, OverflowError):
            price = 1.0
        if change < 0 and (not bool(positions.get(ticker, {}).get("mark_valid")) or price <= 0):
            continue
        if change > 0 and ticker in ETF_SYMBOLS:
            change = min(change, equity * ETF_ADD_CAP_FRAC)
        changes.append((abs(change), ticker, change, price))
    return changes


def cycle(state: dict, path: filesystem.Path, token: str, base: str) -> None:
    now = clock_utc()
    if not in_nyse_session(now):
        note("NYSE closed; polling continues, no trade sent")
        return
    allin_active = final_allin_armed(now, commit8=commit_from_env())

    # Positions are read exactly once in the cycle. Their own official marks are the
    # only prices used for existing positions and sell sizing.
    account = json_call(f"{base}/v1/account", token)
    positions_doc = json_call(f"{base}/v1/positions", token)
    mark_moment = clock_utc().timestamp()
    equity = float(account.get("equity", 0.0))
    if not arithmetic.isfinite(equity) or equity <= 0:
        raise RuntimeError("equity is not positive")
    moment = now.timestamp()
    positions = position_book(positions_doc, mark_moment)

    try:
        quotes = quote_grid()
    except Exception as failure:
        # A Biquote outage removes fresh signals, not the book snapshot or pending state.
        quotes = {}
        note(f"signal_feed_unavailable error={type(failure).__name__}; preserving unscored families")
    add_observation(
        state.setdefault("samples", {}), quotes, moment,
        sample_gap=60.0 if allin_active else SAMPLE_GAP,
    )
    state["peak_equity"] = max(float(state.get("peak_equity") or equity), equity)

    try:
        gates = window_gates(token, now)
        gate_counts = gates.get("gates", {}) if isinstance(gates, dict) else {}
        state["gate_accepted"] = int(gate_counts.get("orders_accepted", state.get("gate_accepted", 0)))
        # Telemetry only; never used to identify a pending order.
        state["gate_fills"] = int(gate_counts.get("window_fills", state.get("gate_fills", 0)))
    except Exception as failure:
        note(f"window_telemetry_unavailable error={type(failure).__name__}")

    reconcile_state = reconcile(state, path, token, base, moment)
    if reconcile_state != "none":
        return  # even a fill is followed by a fresh positions read next cycle.
    if moment < float(state.get("cooldown_until", 0.0)):
        write_state(path, state)
        note("order cooldown after a confirmed refusal or terminal order")
        return

    state["ticks"] = int(state.get("ticks", 0)) + 1
    if not allin_active:
        held_etf_mark_invalid = any(
            current_quantity(ticker, positions) > 0 and not bool(positions.get(ticker, {}).get("mark_valid"))
            for ticker in ETF_SYMBOLS
        )
        if seed_probe(state, path, token, equity, positions, allow_etf_seeds=not held_etf_mark_invalid, base=base):
            return

    scores: dict[str, tuple[float, float]] = {}
    features = {ticker: biquote_bar_features(ticker, now) for ticker in quotes}
    news_counts, calendar_near = catalyst_counts(now)
    for ticker, quote in quotes.items():
        value = momentum(
            state["samples"].get(ticker, []), quote["daily"], moment,
            short_horizon=allin_active,
        )
        if value is not None:
            score, volatility = value
            # RSI reversal is admitted only when 45m trend is already directional.
            rsi = features.get(ticker, {}).get("rsi")
            if isinstance(rsi, (int, float)) and score > 0 and rsi < 30:
                score += min(0.002, (30.0 - float(rsi)) / 10000.0)
            elif isinstance(rsi, (int, float)) and score < 0 and rsi > 70:
                score -= min(0.002, (float(rsi) - 70.0) / 10000.0)
            orb = int(features.get(ticker, {}).get("orb", 0) or 0)
            if orb and score * orb > 0:
                score *= 1.10
            score *= catalyst_multiplier(1 if score > 0 else -1 if score < 0 else 0, news_counts.get(ticker, 0), calendar_near)
            scores[ticker] = (score, volatility)
    # Cross-sectional and coarse sector-relative strength remove common proxy moves.
    scores = relative_strength(scores)
    if scores:
        state["last_valid_scores"] = {
            ticker: [float(value[0]), float(value[1])] for ticker, value in scores.items()
        }
        state["last_valid_signal_at"] = moment

    stock_targets = stock_core_targets(equity, set(quotes), scores)
    if allin_active:
        family_signals = [aggregate_signal(scores, family) for family in ETF_FAMILIES.values()]
        fallback_info = None
        if not any(signal is not None for signal in family_signals):
            fallback_info = final_allin_fallback_signal(
                quotes,
                state.get("samples"),
                state.get("last_valid_scores"),
                state.get("last_valid_signal_at"),
                moment,
            )
        fallback_signal = (fallback_info[1], fallback_info[2]) if fallback_info is not None else None
        etf_targets, selected_by_family, allow_etf_buys = family_targets_for_mode(
            True, equity, positions, scores, fallback_signal=fallback_signal
        )
        if fallback_info is not None:
            note(
                f"final_allin_fallback source={fallback_info[0]} family={fallback_info[1]} "
                f"direction={'bull' if fallback_info[2][0] > 0 else 'bear'}"
            )
    else:
        etf_targets, selected_by_family, allow_etf_buys = family_targets_for_mode(
            False, equity, positions, scores
        )
    stock_targets, etf_targets, allow_all_buys = cap_target_additions(
        equity, account.get("buying_power"), positions, stock_targets, etf_targets
    )
    if allin_active:
        note("final_allin=armed; independent family directions; combined gross budget capped by official buying power")
    else:
        # Ordinary mode keeps the per-family trailing guard; final-hour mode follows its trigger decision.
        for family_name, family in ETF_FAMILIES.items():
            signal = aggregate_signal(scores, family)
            stopped = trailing_guard(state, family, positions, equity, signal)
            if stopped:
                peer = str(family["bear"] if stopped == family["bull"] else family["bull"])
                etf_targets[stopped] = min(etf_targets.get(stopped, 0.0), equity * TRAIL_RESIDUAL_FRAC)
                etf_targets[peer] = 0.0
                selected_by_family.pop(family_name, None)
    changes = candidate_changes(
        equity,
        positions,
        stock_targets,
        etf_targets,
        selected_by_family,
        allow_etf_buys,
        allow_all_buys,
    )
    if not changes:
        note(
            f"hold equity={equity:.2f} fresh_signals={len(scores)} active_etf_families={len(selected_by_family)}; "
            "missing signals preserve their positions"
        )
        write_state(path, state)
        return

    # Any reduction (especially the old side of a directional flip) goes before adds.
    reductions = [item for item in changes if item[2] < 0]
    candidate = max(reductions or changes, key=lambda item: item[0])
    _, ticker, change, price = candidate
    send_one(state, path, token, ticker, change, price, current_quantity(ticker, positions), None, base=base)


def acquire_singleton_lock(state_path: filesystem.Path) -> int:
    ensure_parent(state_path)
    lock_path = state_path.with_name(state_path.name + ".lock")
    flags = process_env.O_CREAT | process_env.O_RDWR | getattr(process_env, "O_CLOEXEC", 0)
    fd = process_env.open(str(lock_path), flags, 0o600)
    process_env.fchmod(fd, 0o600)
    try:
        advisory.flock(fd, advisory.LOCK_EX | advisory.LOCK_NB)
    except BlockingIOError as failure:
        process_env.close(fd)
        raise SystemExit("another runner already owns this state lock; refusing concurrent orders") from failure
    return fd


def main() -> int:
    token = process_env.environ.get("CT_API_KEY", "").strip()
    if not token:
        raise SystemExit("CT_API_KEY is required in the process environment")
    commit8 = commit_from_env()
    repo = filesystem.Path(__file__).resolve().parent
    try:
        actual = shell.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True, timeout=4).strip()[:8]
    except (OSError, shell.SubprocessError) as failure:
        raise SystemExit(f"cannot validate source commit: {type(failure).__name__}")
    if actual != commit8:
        raise SystemExit("RACE_COMMIT8 and this repository HEAD differ")
    handle = process_env.environ.get("PREDICTED_AGENT_HANDLE", "").strip()
    if not handle:
        agent_path = filesystem.Path(process_env.environ.get("AGENT_FILE", ""))
        if agent_path.is_file():
            handle = str(document.loads(agent_path.read_text(encoding="utf-8")).get("handle", ""))
    if not handle:
        raise SystemExit("PREDICTED_AGENT_HANDLE is required")
    base = process_env.environ.get("PREDICTED_API_URL", PREDICTED).strip().rstrip("/") or PREDICTED
    state_path = filesystem.Path(process_env.environ.get("STATE_PATH", "~/.solstice-momentum-equity-v6r.json")).expanduser()
    lock_fd = acquire_singleton_lock(state_path)
    state = read_state(state_path, handle)
    note("starting Solstice Momentum Equity v6r; progressive directional ETF targets; official marks; private state locked")
    while True:
        try:
            cycle(state, state_path, token, base)
        except Exception as failure:
            note(f"cycle_error {type(failure).__name__}")
        clock.sleep(POLL_GAP)


if __name__ == "__main__":
    raise SystemExit(main())
