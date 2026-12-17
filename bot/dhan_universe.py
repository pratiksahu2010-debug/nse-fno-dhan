"""Dhan instrument master and 60-fixed + 40 dynamic NSE F&O universe."""
from __future__ import annotations

import csv
import io
import logging
import re
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import requests

log = logging.getLogger("nse-fno.dhan-universe")
IST = ZoneInfo("Asia/Kolkata")
MASTER_URL = "https://images.dhan.co/api-data/api-scrip-master.csv"
MASTER_CACHE_KEY = "dhan_scrip_master_v2"
MAX_DYNAMIC = 40

FIXED_STOCKS = (
    "RELIANCE", "HDFCBANK", "ICICIBANK", "SBIN", "INFY", "TCS",
    "BHARTIARTL", "ITC", "LT", "AXISBANK", "KOTAKBANK", "BAJFINANCE",
    "HINDUNILVR", "MARUTI", "SUNPHARMA", "HINDALCO", "TATASTEEL",
    "HCLTECH", "WIPRO", "NTPC", "POWERGRID", "ONGC", "COALINDIA",
    "ULTRACEMCO", "TITAN", "ASIANPAINT", "M&M", "ADANIENT",
    "ADANIPORTS", "JSWSTEEL", "GRASIM", "TECHM", "INDUSINDBK",
    "BANKBARODA", "PNB", "CANBK", "BEL", "HAL", "DLF",
    "TRENT", "ETERNAL", "JIOFIN", "CHOLAFIN", "SHRIRAMFIN",
    "BAJAJFINSV", "BAJAJ-AUTO", "HEROMOTOCO", "EICHERMOT",
    "CIPLA", "DRREDDY", "DIVISLAB", "APOLLOHOSP", "HDFCLIFE",
    "SBILIFE", "TATACONSUM", "DABUR", "PIDILITIND", "INDIGO",
)
FIXED_INDEXES = (
    ("NSE:NIFTY50-INDEX", "13", "NIFTY"),
    ("NSE:NIFTYBANK-INDEX", "25", "BANKNIFTY"),
)


def _norm(value):
    return re.sub(r"[^A-Z0-9&.-]", "", str(value or "").upper().strip())


def _underlying_key(value):
    key = _norm(value)
    if key in {"NIFTY50", "NIFTY 50"}:
        return "NIFTY"
    if key in {"NIFTYBANK", "NIFTYBANKINDEX", "NIFTYBANKNIFTY"}:
        return "BANKNIFTY"
    return key


def _expiry_date(value):
    raw = str(value or "").strip()
    if not raw or raw.lower() in {"nan", "none", "null"}:
        return None
    for candidate in (raw[:10], raw):
        try:
            return datetime.fromisoformat(candidate).date().isoformat()
        except ValueError:
            pass
    for fmt in ("%d-%b-%Y", "%d-%m-%Y", "%d/%m/%Y"):
        try:
            return datetime.strptime(raw, fmt).date().isoformat()
        except ValueError:
            continue
    return None


def _master_rows(session=None):
    session = session or requests.Session()
    response = session.get(MASTER_URL, timeout=60, stream=True)
    response.raise_for_status()
    response.raw.decode_content = True
    wrapper = io.TextIOWrapper(response.raw, encoding="utf-8", newline="")
    reader = csv.DictReader(wrapper)
    required = {"SEM_SMST_SECURITY_ID", "SEM_EXM_EXCH_ID", "SEM_SEGMENT",
                "SEM_INSTRUMENT_NAME", "SEM_TRADING_SYMBOL", "SEM_LOT_UNITS",
                "SEM_EXPIRY_DATE", "SM_SYMBOL_NAME"}
    if not reader.fieldnames or not required.issubset(set(reader.fieldnames)):
        raise RuntimeError("Dhan compact scrip master is missing required official columns")
    yield from reader


def _parse_master(rows):
    cash = {}
    fno_underlyings = set()
    lot_sizes = {}
    option_symbols = {}
    expiries_by_underlying = {}
    index_rows = {}
    for row in rows:
        exchange = str(row.get("SEM_EXM_EXCH_ID") or "").upper()
        segment = str(row.get("SEM_SEGMENT") or "").upper()
        instrument = str(row.get("SEM_INSTRUMENT_NAME") or "").upper()
        security_id = str(row.get("SEM_SMST_SECURITY_ID") or "").strip()
        trading_symbol = str(row.get("SEM_TRADING_SYMBOL") or "").strip()
        custom = str(row.get("SEM_CUSTOM_SYMBOL") or "").strip()
        symbol_name = str(row.get("SM_SYMBOL_NAME") or "").strip()
        if not security_id or not trading_symbol:
            continue
        if exchange == "NSE" and segment == "E" and instrument == "EQUITY":
            name = _norm(symbol_name or trading_symbol)
            display = symbol_name or trading_symbol
            cash[name] = {"symbol": f"NSE:{display}-EQ", "security_id": security_id,
                          "exchange_segment": "NSE_EQ", "exchange_code": 1,
                          "instrument_type": "EQUITY"}
        if exchange == "NSE" and segment == "D" and instrument == "OPTSTK":
            # Only underlyings with stock options are eligible for option BUY alerts.
            underlying = symbol_name or custom or trading_symbol
            name = _underlying_key(underlying)
            if name:
                fno_underlyings.add(name)
        if exchange == "NSE" and segment == "D" and instrument in {"OPTSTK", "OPTIDX"}:
            try:
                lot = int(float(row.get("SEM_LOT_UNITS") or 0))
            except (TypeError, ValueError):
                lot = 0
            if lot > 0:
                lot_sizes[security_id] = lot
                option_symbols[security_id] = trading_symbol
            underlying = _underlying_key(symbol_name or custom or trading_symbol)
            expiry = _expiry_date(row.get("SEM_EXPIRY_DATE"))
            if underlying and expiry:
                expiries_by_underlying.setdefault(underlying, set()).add(expiry)
        if exchange == "NSE" and segment == "I" and security_id in {"13", "25"}:
            index_rows[security_id] = {"security_id": security_id, "trading_symbol": trading_symbol}
    return {
        "cash": cash, "fno_underlyings": sorted(fno_underlyings),
        "lot_sizes": lot_sizes, "option_symbols": option_symbols,
        "expiries_by_underlying": {
            name: sorted(values) for name, values in expiries_by_underlying.items()
        },
        "index_rows": index_rows,
    }


def load_masters(store=None, session=None):
    cached = store.get_master_cache(MASTER_CACHE_KEY) if store is not None else None
    now = datetime.now(IST)
    if cached:
        payload, updated_at = cached
        stamp = updated_at.astimezone(IST) if updated_at.tzinfo else updated_at.replace(tzinfo=IST)
        if stamp.date() == now.date():
            return payload
    try:
        parsed = _parse_master(_master_rows(session))
    except Exception as exc:
        # A stale derivative master can omit the current expiry's security IDs
        # and lot sizes. Keep the cache for audit, but fail closed across dates.
        raise RuntimeError(f"Dhan scrip master download/parse failed: {type(exc).__name__}") from None
    if store is not None:
        store.save_master_cache(MASTER_CACHE_KEY, parsed)
    return parsed


def _quote_turnover(client_id, token, candidates, session=None):
    """Rank up to 1000 NSE cash instruments per quote call; quote API is 1 req/sec."""
    from bot.ratelimit import gate
    gate.check("dhan_quote")
    session = session or requests.Session()
    ids = [int(candidates[name]["security_id"]) for name in candidates]
    result = {}
    for offset in range(0, len(ids), 1000):
        batch = ids[offset:offset + 1000]
        response = session.post(
            "https://api.dhan.co/v2/marketfeed/quote",
            json={"NSE_EQ": batch},
            headers={"access-token": token, "dhanClientId": str(client_id),
                     "Content-Type": "application/json"},
            timeout=20,
        )
        if response.status_code == 429:
            raise gate.hit("dhan_quote", "429", http_status=429)
        if response.status_code != 200:
            raise RuntimeError(f"Dhan quote API failed (HTTP {response.status_code})")
        body = response.json()
        if not isinstance(body, dict) or body.get("status") != "success":
            raise RuntimeError("Dhan quote API returned an unsuccessful response")
        segment = (body.get("data") or {}).get("data", {}).get("NSE_EQ")
        if segment is None:
            segment = (body.get("data") or {}).get("NSE_EQ") or {}
        reverse = {str(value["security_id"]): name for name, value in candidates.items()}
        for security_id, quote in (segment or {}).items():
            name = reverse.get(str(security_id))
            if not name or not isinstance(quote, dict):
                continue
            try:
                volume = float(quote.get("volume") or 0)
                avg = float(quote.get("average_price") or quote.get("last_price") or 0)
                turnover = avg * volume
                if turnover > 0:
                    result[name] = turnover
            except (TypeError, ValueError):
                continue
        if offset + 1000 < len(ids):
            time.sleep(1.05)
    return result


def validate_universe(rows, masters):
    problems = []
    if len(rows) != 100:
        problems.append(f"expected 100 instruments, found {len(rows)}")
    if len({row.get("symbol") for row in rows}) != len(rows):
        problems.append("duplicate symbols")
    fixed = [r for r in rows if r.get("selection_type") == "fixed"]
    dynamic = [r for r in rows if r.get("selection_type") == "dynamic"]
    if len(fixed) != 60 or len(dynamic) != 40:
        problems.append(f"expected 60 fixed + 40 dynamic, found {len(fixed)} + {len(dynamic)}")
    known = {v["symbol"]: v["security_id"] for v in masters["cash"].values()}
    known.update({"NSE:NIFTY50-INDEX": "13", "NSE:NIFTYBANK-INDEX": "25"})
    expected_fixed = {masters["cash"][name]["symbol"] for name in FIXED_STOCKS
                      if name in masters["cash"]}
    expected_fixed.update(item[0] for item in FIXED_INDEXES)
    if {r.get("symbol") for r in fixed} != expected_fixed:
        problems.append("fixed universe does not match the configured 58 stocks plus two indices")
    cash_name_by_symbol = {value["symbol"]: name for name, value in masters["cash"].items()}
    fno_names = set(masters.get("fno_underlyings", []))
    for row in rows:
        symbol = row.get("symbol")
        if symbol not in known:
            problems.append(f"unknown Dhan instrument {symbol}")
        elif str(row.get("instrument_id")) != known[symbol]:
            problems.append(f"security ID mismatch for {symbol}")
        elif row.get("selection_type") == "dynamic":
            name = cash_name_by_symbol.get(symbol)
            if not name or name not in fno_names or name in set(FIXED_STOCKS):
                problems.append(f"dynamic instrument is not an eligible non-fixed F&O underlying: {symbol}")
    return problems


def build_universe(client_id, access_token, store=None, masters=None):
    masters = masters if masters is not None else load_masters(store)
    today = datetime.now(IST).date()
    missing_indexes = [security_id for _symbol, security_id, _label in FIXED_INDEXES
                       if security_id not in masters.get("index_rows", {})]
    if missing_indexes:
        raise RuntimeError(f"Dhan master is missing required NSE index security IDs: {missing_indexes}")
    instrument_map = {}
    underlying_map = {}
    for name, item in masters["cash"].items():
        instrument_map[item["symbol"]] = item
        underlying_map[item["symbol"]] = {
            "security_id": item["security_id"], "exchange_segment": "NSE_EQ"
        }
    for symbol, security_id, label in FIXED_INDEXES:
        item = {"symbol": symbol, "security_id": security_id,
                "exchange_segment": "IDX_I", "exchange_code": 0,
                "instrument_type": "INDEX"}
        instrument_map[symbol] = item
        underlying_map[symbol] = {"security_id": security_id, "exchange_segment": "IDX_I"}

    cached = store.load_universe(today) if store is not None else []
    if cached:
        problems = validate_universe(cached, masters)
        if not problems:
            rows = cached
            source = "same_day_cache"
        else:
            log.warning("Dhan cached universe rejected: %s", "; ".join(problems[:8]))
            rows = []
    else:
        rows = []
    if not rows:
        missing = [name for name in FIXED_STOCKS
                   if name not in masters["cash"] or name not in set(masters["fno_underlyings"])]
        if missing:
            raise RuntimeError(f"Dhan fixed F&O universe validation failed: {missing}")
        fixed_symbols = [masters["cash"][name]["symbol"] for name in FIXED_STOCKS]
        fixed_symbols.extend([item[0] for item in FIXED_INDEXES])
        candidates = {
            name: masters["cash"][name]
            for name in masters["fno_underlyings"]
            if name in masters["cash"] and name not in set(FIXED_STOCKS)
        }
        turnover = _quote_turnover(client_id, access_token, candidates)
        dynamic_names = [
            name for name, _ in sorted(turnover.items(), key=lambda pair: pair[1], reverse=True)
        ][:MAX_DYNAMIC]
        if len(dynamic_names) != MAX_DYNAMIC:
            raise RuntimeError(
                f"Dhan produced only {len(dynamic_names)}/40 liquid dynamic F&O underlyings; "
                "refusing an incomplete 100-symbol universe"
            )
        rows = (
            [{"symbol": symbol, "instrument_id": instrument_map[symbol]["security_id"],
              "selection_type": "fixed"} for symbol in fixed_symbols]
            + [{"symbol": candidates[name]["symbol"],
                "instrument_id": candidates[name]["security_id"],
                "selection_type": "dynamic"} for name in dynamic_names]
        )
        problems = validate_universe(rows, masters)
        if problems:
            raise RuntimeError("Dhan new universe validation failed: " + "; ".join(problems[:10]))
        if store is not None:
            store.save_universe(today, rows)
        source = "fresh_turnover_ranking"

    ordered = sorted(rows, key=lambda r: (r["selection_type"] != "fixed", r["symbol"]))
    symbols = tuple(row["symbol"] for row in ordered)
    meta = {
        "selection_date": today.isoformat(), "fixed_count": 60, "dynamic_count": 40,
        "total_count": 100, "source": source,
        "instrument_map": {symbol: instrument_map[symbol] for symbol in symbols},
        "underlying_map": underlying_map,
        "lot_size_by_id": masters["lot_sizes"],
        "option_symbol_by_id": masters["option_symbols"],
        "expiry_by_underlying": {
            symbol: masters["expiries_by_underlying"].get(name, [])
            for name, item in masters["cash"].items()
            for symbol in [item["symbol"]]
        } | {
            symbol: masters["expiries_by_underlying"].get(label, [])
            for symbol, _security_id, label in FIXED_INDEXES
        },
    }
    log.info("Dhan universe ready source=%s fixed=60 dynamic=40 total=100", source)
    return symbols, meta
