"""Kotak Neo scrip-master backed 60 fixed + 40 turnover-ranked NSE F&O universe."""
from __future__ import annotations

import io
import logging
import time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pandas as pd
import requests

from bot.dhan_universe import FIXED_STOCKS, FIXED_INDEXES
from bot.kotak_quotes import quote_rows

log = logging.getLogger("nse-fno.kotak-universe")
IST = ZoneInfo("Asia/Kolkata")
CACHE_KEY = "kotak_scrip_master_v1"
QUOTE_BATCH_SIZE = 25  # Kotak currently rejects some requests at exactly 50 symbols.


def _clean(value):
    text = str(value or "").strip()
    return "" if text.lower() in {"nan", "none", "null"} else text


def _expiry(value):
    try:
        raw = float(value)
        if raw <= 0:
            return None
        # Kotak NSE F&O expiry is epoch with this documented offset.
        return datetime.fromtimestamp(raw + 315511200, timezone.utc).astimezone(IST).date().isoformat()
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def load_masters(store=None, consumer_key=None, client=None, session=None):
    cached = store.get_master_cache(CACHE_KEY) if store is not None else None
    today = datetime.now(IST).date()
    if cached:
        payload, updated = cached
        stamp = updated.astimezone(IST) if updated.tzinfo else updated.replace(tzinfo=IST)
        if stamp.date() == today:
            return payload
    if client is None:
        from neo_api_client import NeoAPI
        client = NeoAPI(consumer_key=consumer_key, environment="prod")
    paths = client.scrip_master()
    files = (paths or {}).get("filesPaths") if isinstance(paths, dict) else None
    if not files:
        raise RuntimeError("Kotak scrip master did not return downloadable file paths")
    cm_url = next((x for x in files if "nse_cm" in x.lower()), None)
    fo_url = next((x for x in files if "nse_fo" in x.lower()), None)
    if not cm_url or not fo_url:
        raise RuntimeError("Kotak scrip master is missing NSE cash or F&O segment")
    session = session or requests.Session()
    def read_csv(url):
        response = session.get(url, timeout=60)
        response.raise_for_status()
        return pd.read_csv(io.BytesIO(response.content), dtype=str).fillna("")
    cm, fo = read_csv(cm_url), read_csv(fo_url)
    required = {"pSymbol", "pExchSeg", "pSymbolName", "pTrdSymbol", "pGroup"}
    if not required.issubset(cm.columns) or not required.issubset(fo.columns):
        raise RuntimeError("Kotak scrip master columns do not match the documented schema")
    cash = {}
    for row in cm.to_dict("records"):
        if _clean(row.get("pExchSeg")).lower() != "nse_cm":
            continue
        if _clean(row.get("pGroup")).upper() != "EQ":
            continue
        name = _clean(row.get("pSymbolName")).upper()
        token = _clean(row.get("pSymbol"))
        if name and token:
            cash[name] = {"symbol": f"NSE:{name}-EQ", "security_id": token,
                          "exchange_segment": "nse_cm", "exchange_code": "nse_cm",
                          "instrument_type": "EQUITY"}
    # Index instruments are not equity-group records on all master versions.
    for row in cm.to_dict("records"):
        name = _clean(row.get("pSymbolName")).upper()
        if name in {"NIFTY", "BANKNIFTY"} and _clean(row.get("pSymbol")):
            label = "NIFTY50" if name == "NIFTY" else "NIFTYBANK"
            cash[label] = {"symbol": f"NSE:{label}-INDEX", "security_id": _clean(row.get("pSymbol")),
                           "exchange_segment": "nse_cm", "exchange_code": "nse_cm",
                           "instrument_type": "INDEX", "underlying": name}
    fno_underlyings, lot_sizes, option_symbols, expiries = set(), {}, {}, {}
    for row in fo.to_dict("records"):
        if _clean(row.get("pExchSeg")).lower() != "nse_fo":
            continue
        inst = _clean(row.get("pInstType")).upper()
        name = _clean(row.get("pSymbolName")).upper()
        token = _clean(row.get("pSymbol"))
        if not name or not token:
            continue
        if inst == "OPTSTK":
            fno_underlyings.add(name)
        if inst in {"OPTSTK", "OPTIDX"}:
            try:
                lot = int(float(_clean(row.get("lLotSize")) or 0))
            except ValueError:
                lot = 0
            if lot > 0:
                lot_sizes[token] = lot
                option_symbols[token] = _clean(row.get("pTrdSymbol"))
            exp = _expiry(row.get("lExpiryDate"))
            if exp:
                expiries.setdefault(name, set()).add(exp)
    parsed = {
        "cash": cash, "fno_underlyings": sorted(fno_underlyings),
        "lot_sizes": lot_sizes, "option_symbols": option_symbols,
        "expiries_by_underlying": {k: sorted(v) for k, v in expiries.items()},
    }
    if store is not None:
        store.save_master_cache(CACHE_KEY, parsed)
    return parsed


def _quote_turnover(client, candidates):
    names = list(candidates)
    turnover = {}
    for offset in range(0, len(names), QUOTE_BATCH_SIZE):
        batch_names = names[offset:offset + QUOTE_BATCH_SIZE]
        tokens = [{"instrument_token": candidates[n]["security_id"], "exchange_segment": "nse_cm"}
                  for n in batch_names]
        from bot.ratelimit import classify, gate
        gate.check("kotak_market_data")
        try:
            response = client.quotes(instrument_tokens=tokens, quote_type="all")
        except Exception as exc:
            rate_kind = classify(message=str(exc))
            if rate_kind:
                raise gate.hit("kotak_market_data", rate_kind, detail=str(exc)[:240]) from exc
            raise
        rows = quote_rows(response, context="Kotak cash-market quote batch")
        reverse = {str(candidates[n]["security_id"]): n for n in batch_names}
        for quote in rows:
            token = str(quote.get("exchange_token") or quote.get("instrument_token") or "")
            name = reverse.get(token)
            if not name:
                continue
            try:
                volume = float(quote.get("last_volume") or 0)
                avg = float(quote.get("avg_cost") or quote.get("ltp") or 0)
                value = volume * avg
                if value > 0:
                    turnover[name] = value
            except (TypeError, ValueError):
                continue
        # Share the conservative market-data cadence used by historical/option APIs.
        if offset + QUOTE_BATCH_SIZE < len(names):
            time.sleep(3.2)
    return turnover


def build_universe(consumer_key, token=None, store=None, masters=None, client=None):
    if client is None:
        from neo_api_client import NeoAPI
        client = NeoAPI(consumer_key=consumer_key, environment="prod")
    masters = masters if masters is not None else load_masters(store, consumer_key, client)
    cash = masters["cash"]
    missing = [name for name in FIXED_STOCKS if name not in cash or name not in masters["fno_underlyings"]]
    if missing:
        raise RuntimeError("Kotak master missing configured fixed F&O names: " + ", ".join(missing))
    index_names = {"NSE:NIFTY50-INDEX": "NIFTY50", "NSE:NIFTYBANK-INDEX": "NIFTYBANK"}
    fixed_symbols = [cash[name]["symbol"] for name in FIXED_STOCKS]
    fixed_symbols.extend(index_names)
    instrument_map = {item["symbol"]: item for item in cash.values()}
    underlying_map = {}
    for symbol, item in instrument_map.items():
        underlying_map[symbol] = {
            "security_id": item["security_id"], "exchange_segment": "nse_cm",
            "underlying": item.get("underlying") or symbol.split(":")[-1].replace("-EQ", "")
        }
    candidates = {name: cash[name] for name in masters["fno_underlyings"]
                  if name in cash and name not in set(FIXED_STOCKS)}
    turnover = _quote_turnover(client, candidates)
    dynamic_names = [name for name, _ in sorted(turnover.items(), key=lambda x: x[1], reverse=True)[:40]]
    if len(dynamic_names) != 40:
        raise RuntimeError(f"Kotak returned only {len(dynamic_names)}/40 liquid dynamic F&O names")
    rows = ([{"symbol": s, "instrument_id": instrument_map[s]["security_id"], "selection_type": "fixed"}
             for s in fixed_symbols] +
            [{"symbol": candidates[n]["symbol"], "instrument_id": candidates[n]["security_id"],
              "selection_type": "dynamic"} for n in dynamic_names])
    if len(rows) != 100 or len({r["symbol"] for r in rows}) != 100:
        raise RuntimeError("Kotak universe failed exact 60 fixed + 40 dynamic validation")
    if store is not None:
        store.save_universe(datetime.now(IST).date(), rows)
    symbols = tuple(r["symbol"] for r in rows)
    selected = set(symbols)
    instrument_map = {s: instrument_map[s] for s in selected}
    expiry_by_underlying = {}
    for symbol, details in underlying_map.items():
        key = details["underlying"]
        expiry_by_underlying[symbol] = masters["expiries_by_underlying"].get(key, [])
    return symbols, {
        "selection_date": datetime.now(IST).date().isoformat(),
        "fixed_count": 60, "dynamic_count": 40, "total_count": 100,
        "source": "kotak_scrip_master_turnover_ranking",
        "instrument_map": instrument_map, "underlying_map": underlying_map,
        "lot_size_by_id": masters["lot_sizes"],
        "option_symbol_by_id": masters["option_symbols"],
        "expiry_by_underlying": expiry_by_underlying,
    }
