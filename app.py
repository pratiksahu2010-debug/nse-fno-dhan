import hashlib
import logging
import os
import random
import secrets
import threading
import time as time_module
from datetime import datetime, time, timedelta
from urllib.parse import urlencode
from zoneinfo import ZoneInfo

import requests
from flask import Flask, jsonify, redirect, request, make_response

from bot.config import Settings
from bot.database import Store
from bot.runtime import runtime_snapshot, update_runtime
from bot.market import in_session, _holiday_set
from bot.ratelimit import classify, find_rate_limit

app = Flask(__name__)
IST = ZoneInfo("Asia/Kolkata")
log = logging.getLogger("nse-fno.web")

# Render Free has no always-on background-worker entitlement. Run the scanner
# as a daemon thread inside this single Gunicorn web process instead.
_scanner_lock = threading.Lock()
_scanner_started = False
_scanner_thread = None
_store_init_lock = threading.Lock()
_store_initialized = False

# One threshold for every endpoint. The lease keeper heartbeats every 15s.
HEARTBEAT_MAX_AGE_SECONDS = 60
TICK_MAX_AGE_SECONDS = 120
EXPECTED_EXITS = {"session_closed", "token_expired", "token_changed"}


def _scanner_retry_delay(exc, failure_streak):
    delay = min(900, 60 * (2 ** min(max(int(failure_streak) - 1, 0), 4)))
    rate_limited = find_rate_limit(exc) is not None or classify(message=str(exc)) is not None
    return max(300, delay) if rate_limited else delay


def _retry_plan(exc, failure_streak, rng=random.random):
    """Return (delay_seconds, state, rate_limit_info) for a failed scanner run."""
    limited = find_rate_limit(exc)
    if limited is not None:
        # Wait out the recorded window, plus jitter. Never wake up inside it.
        delay = max(60.0, limited.remaining) + 30 * rng()
        return delay, "rate_limited", {"endpoint": limited.endpoint, "code": limited.code}
    return _scanner_retry_delay(exc, failure_streak) * (1 + 0.2 * rng()), "backoff", None


def _scanner_cycle(failure_streak, sleep=time_module.sleep):
    """Run the scanner once and sleep as appropriate. Returns the new failure streak."""
    update_runtime(state="starting", lease_active=False, feed_connected=False, feed_healthy=False,
                   subscription_status=None, first_tick_count=0, retry_in_seconds=None, next_retry_at=None)
    try:
        import asyncio
        from main import run as scanner_run
        reason = asyncio.run(scanner_run())
        if reason in EXPECTED_EXITS:
            log.info("Scanner cycle ended (%s); starting the next cycle shortly", reason)
            update_runtime(last_error_type=None, rate_limit=None)
            sleep(15)
            return 0
        log.error("Scanner exited unexpectedly; retrying in 60 seconds")
        delay, state, info, error_type = 60, "backoff", None, None
        failure_streak = 0
    except Exception as exc:
        failure_streak += 1
        log.exception("Scanner process failed")
        delay, state, info = _retry_plan(exc, failure_streak)
        error_type = type(exc).__name__
    next_retry = datetime.now(IST) + timedelta(seconds=delay)
    log.warning("Scanner retry scheduled state=%s retry_delay=%.0fs next_retry_at=%s consecutive_failures=%d rate_limit=%s",
                state, delay, next_retry.isoformat(timespec="seconds"), failure_streak, info)
    update_runtime(state=state, lease_active=False, feed_connected=False, feed_healthy=False,
                   last_error_type=error_type, retry_in_seconds=round(delay),
                   next_retry_at=next_retry.isoformat(timespec="seconds"), rate_limit=info)
    sleep(delay)
    return failure_streak


def _scanner_runner():
    failure_streak = 0
    while True:
        failure_streak = _scanner_cycle(failure_streak)


def _ensure_scanner_started():
    global _scanner_started, _scanner_thread
    with _scanner_lock:
        if _scanner_thread is not None and _scanner_thread.is_alive():
            return
        _scanner_started = True
        _scanner_thread = threading.Thread(
            target=_scanner_runner,
            name="dhan-market-scanner",
            daemon=True,
        )
        _scanner_thread.start()
        log.info("Started embedded scanner thread in the Render web process")


@app.before_request
def start_embedded_scanner():
    # The first health/login/status request after a cold start also wakes scanner.
    _ensure_scanner_started()


def _store():
    global _store_initialized
    cfg = Settings.from_env()
    if not cfg.database_url:
        raise RuntimeError("DATABASE_URL is required")
    store = Store(cfg.database_url)
    try:
        if not _store_initialized:
            with _store_init_lock:
                if not _store_initialized:
                    store.initialize()
                    _store_initialized = True
        return store
    except Exception:
        store.close()
        raise


@app.get("/")
def index():
    return jsonify({
        "service": "NSE F&O Kotak Neo liquidity signal bot",
        "mode": "signal-only",
        "scanner_mode": "embedded_web_process",
        "login": "/login",
        "auth_status": "/auth/status",
    })


@app.get("/ping")
def ping():
    # Empty response for an external uptime monitor; the before_request hook
    # also starts the embedded scanner after a cold start.
    return "", 204


def _scanner_health():
    state = runtime_snapshot()
    thread_alive = bool(_scanner_thread is not None and _scanner_thread.is_alive())
    now = datetime.now(IST)
    def age_seconds(value):
        if not value:
            return None
        try:
            stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return max(0.0, (datetime.now(stamp.tzinfo) - stamp).total_seconds())
        except (TypeError, ValueError):
            return None
    heartbeat_age = age_seconds(state.get("last_heartbeat_at"))
    tick_age = age_seconds(state.get("last_tick_at"))
    subscription_confirmed = state.get("subscription_status", state.get("subscription_ack_status")) in {"ok", "first_tick_received"}
    expected_symbols = max(0, int(state.get("symbols") or 0))
    symbols_seen = max(0, int(state.get("symbols_seen") or 0))
    symbol_coverage_status = (
        "unknown" if expected_symbols == 0 else
        "none" if symbols_seen == 0 else
        "complete" if symbols_seen >= expected_symbols else
        "partial"
    )
    ready = bool(
        thread_alive and state.get("state") == "scanning"
        and heartbeat_age is not None and heartbeat_age <= HEARTBEAT_MAX_AGE_SECONDS
        and tick_age is not None and tick_age <= TICK_MAX_AGE_SECONDS
        and state.get("feed_connected") and subscription_confirmed
        and state.get("feed_healthy") is not False
    )
    return {
        "scanner_state": state.get("state"),
        "scanner_thread_alive": thread_alive,
        "scanner_ready": ready,
        "feed_subscription_confirmed": subscription_confirmed,
        "last_heartbeat_age_seconds": round(heartbeat_age, 1) if heartbeat_age is not None else None,
        "last_tick_age_seconds": round(tick_age, 1) if tick_age is not None else None,
        "tick_count": state.get("tick_count", 0),
        "symbols": expected_symbols,
        "symbols_seen": symbols_seen,
        "symbol_coverage_status": symbol_coverage_status,
        "symbol_coverage_percent": round(100 * symbols_seen / expected_symbols, 1) if expected_symbols else None,
        "symbols_missing_count": len(state.get("symbols_missing", []) or []),
        "symbols_missing": state.get("symbols_missing", []),
        "symbol_tick_counts": state.get("symbol_tick_counts", {}),
        "symbol_last_tick_age_seconds": {
            symbol: round(max(0.0, time_module.time() - float(epoch)), 1)
            for symbol, epoch in (state.get("symbol_last_tick_epoch", {}) or {}).items()
        },
        "first_tick_count": state.get("first_tick_count", state.get("subscription_ack_count", 0)),
        "subscription_status": state.get("subscription_status", state.get("subscription_ack_status")),
        "lease_active": state.get("lease_active", False),
        "feed_connected": state.get("feed_connected", False),
        "last_error_type": state.get("last_error_type"),
        "retry_in_seconds": state.get("retry_in_seconds"),
        "next_retry_at": state.get("next_retry_at"),
        "rate_limit": state.get("rate_limit"),
        "universe": state.get("universe"),
        "feed": state.get("feed") or {},
        "feed_healthy": bool(state.get("feed_healthy")),
        "candles": state.get("candles") or {},
        "strategy": state.get("strategy") or {},
        "telegram": state.get("telegram") or {},
        "render_free_limitation": "scanner stops when the free web service sleeps",
    }


def _market_clock(now=None):
    now = now or datetime.now(IST)
    if now.tzinfo is None:
        now = now.replace(tzinfo=IST)
    now = now.astimezone(IST)
    if now.weekday() >= 5:
        reason = "weekend"
    elif now.date() in _holiday_set():
        reason = "nse_holiday"
    elif now.time() < time(9, 15):
        reason = "pre_market"
    elif now.time() > time(15, 30):
        reason = "post_market"
    else:
        reason = "regular_session"
    return {
        "is_open": reason == "regular_session",
        "reason": reason,
        "timezone": "Asia/Kolkata",
        "local_time": now.isoformat(),
    }


def _health_diagnostics():
    cfg = Settings.from_env()
    scanner = _scanner_health()
    market = _market_clock()
    db_ok = False
    db_lease_active = False
    token_valid = False
    token_expires_at = None
    db_error = None
    outbox = None
    try:
        store = _store()
        try:
            with store.pool.connection() as connection:
                connection.execute("SELECT 1").fetchone()
            db_ok = True
            db_lease_active = store.scanner_lease_active()
            if hasattr(store, "outbox_summary"):
                outbox = store.outbox_summary()
            token_row = store.kotak_token_status()
            if token_row:
                token_expires_at = token_row[0].isoformat()
                token_valid = token_row[0] > datetime.now(token_row[0].tzinfo)
        finally:
            store.close()
    except Exception as exc:
        db_error = type(exc).__name__
        log.exception("Health database check failed")

    heartbeat_age = scanner.get("last_heartbeat_age_seconds")
    heartbeat_fresh = heartbeat_age is not None and heartbeat_age <= HEARTBEAT_MAX_AGE_SECONDS
    app_configured = bool(cfg.client_id and cfg.kotak_mobile_number and cfg.kotak_ucc and cfg.dhan_pin and cfg.dhan_totp_secret)
    thread_alive = scanner["scanner_thread_alive"]
    runtime_lease = bool(scanner["lease_active"])
    lease_ok = db_lease_active and runtime_lease
    state = scanner.get("scanner_state")
    if market["is_open"]:
        expected_state = "scanning"
    elif token_valid:
        expected_state = "waiting_for_session"
    else:
        expected_state = "waiting_for_auth"

    checks = {
        "database": {"ok": db_ok, "error_type": db_error},
        "kotak_app_configuration": {"ok": app_configured},
        "kotak_session": {
            "ok": token_valid,
            "status": "valid" if token_valid else "token_generation_pending",
            "expires_at": token_expires_at,
        },
        "scanner_thread": {"ok": thread_alive},
        "scanner_lease": {"ok": lease_ok, "database_active": db_lease_active,
                          "runtime_active": runtime_lease},
        "scanner_heartbeat": {"ok": heartbeat_fresh,
                              "age_seconds": heartbeat_age},
        "market_data_feed": {
            "required_now": market["is_open"],
            "ok": bool(scanner["feed_connected"]) if market["is_open"] else None,
            "status": ("connected" if scanner["feed_connected"] else "not_connected")
                      if market["is_open"] else "not_required_outside_market_hours",
            "symbol_coverage": scanner.get("symbol_coverage_status"),
            "symbols_seen": scanner.get("symbols_seen", 0),
            "symbols_expected": scanner.get("symbols", 0),
            "coverage_percent": scanner.get("symbol_coverage_percent"),
        },
        "first_tick_proof": {
            "required_now": market["is_open"],
            "ok": scanner.get("feed_subscription_confirmed", False) if market["is_open"] else None,
            "status": scanner.get("subscription_status"),
            "first_tick_count": scanner.get("first_tick_count", 0),
        },
    }

    components = _components(scanner, market, token_valid, token_expires_at,
                             thread_alive, db_lease_active, heartbeat_fresh, outbox, cfg)

    base_healthy = db_ok and app_configured and thread_alive and lease_ok and heartbeat_fresh
    if state == "rate_limited":
        health_status = "external_rate_limit"
        healthy = False
    elif not db_ok or not thread_alive or not lease_ok or not heartbeat_fresh:
        health_status = "degraded"
        healthy = False
    elif not app_configured:
        health_status = "configuration_error"
        healthy = False
    elif not market["is_open"] and state == "waiting_for_session":
        health_status = "healthy_outside_market_hours" if token_valid else "kotak_auth_generation_pending"
        healthy = base_healthy
    elif not market["is_open"] and state == "waiting_for_auth" and not token_valid:
        health_status = "kotak_auth_generation_pending"
        healthy = base_healthy
    elif market["is_open"] and scanner["scanner_ready"]:
        if scanner.get("symbol_coverage_status") == "complete":
            health_status = "healthy_market_open"
        else:
            health_status = "healthy_market_open_partial_coverage"
        healthy = True
    elif market["is_open"]:
        health_status = "degraded_market_open"
        healthy = False
    else:
        health_status = "degraded_unexpected_scanner_state"
        healthy = False

    return {
        "status": health_status,
        "healthy": healthy,
        "market": market,
        "expected_scanner_state": expected_state,
        "actual_scanner_state": state,
        "checks": checks,
        "components": components,
        "database_configured": bool(cfg.database_url),
        "kotak_app_configured": app_configured,
        "database_lease_active": db_lease_active,
        "scanner_mode": "embedded_web_process",
        **scanner,
    }


def _components(scanner, market, token_valid, token_expires_at, thread_alive,
                db_lease_active, heartbeat_fresh, outbox, cfg):
    is_open = market["is_open"]
    ages = scanner.get("symbol_last_tick_age_seconds") or {}
    fresh = sum(1 for age in ages.values() if age <= TICK_MAX_AGE_SECONDS)
    universe = scanner.get("universe") or {}
    strategy = scanner.get("strategy") or {}
    totals = strategy.get("totals") or {}
    telegram = scanner.get("telegram") or {}
    tick_age = scanner.get("last_tick_age_seconds")

    def live(value):
        return value if is_open else "not_required_outside_market_hours"

    if not getattr(cfg, "enable_telegram_alerts", False):
        telegram_state = "disabled (ENABLE_TELEGRAM_ALERTS is not true)"
    elif telegram.get("config_ok") is False:
        telegram_state = "misconfigured"
    elif telegram.get("last_delivery_error"):
        telegram_state = "delivery_error"
    elif telegram.get("config_ok"):
        telegram_state = "ready"
    else:
        telegram_state = "unverified"

    return {
        "web_process": {"state": "up"},
        "scanner_thread": {"state": "alive" if thread_alive else "dead",
                           "scanner_state": scanner.get("scanner_state"),
                           "last_error_type": scanner.get("last_error_type"),
                           "next_retry_at": scanner.get("next_retry_at"),
                           "rate_limit": scanner.get("rate_limit")},
        "scanner_lease": {"state": ("held" if db_lease_active and scanner.get("lease_active") and heartbeat_fresh
                                    else "held_elsewhere_or_stale" if db_lease_active else "not_held"),
                          "heartbeat_age_seconds": scanner.get("last_heartbeat_age_seconds"),
                          "heartbeat_max_age_seconds": HEARTBEAT_MAX_AGE_SECONDS},
        "universe": {"state": "ready" if universe.get("total_count") == 100 else "not_ready", **universe},
        "kotak_token": {"state": "unexpired" if token_valid else "token_required_or_expired",
                        "expires_at": token_expires_at},
        "websocket": {"state": live("connected" if scanner.get("feed_connected") else "disconnected"),
                      **(scanner.get("feed") or {})},
        "first_tick_proof": {"state": live("received" if scanner.get("feed_subscription_confirmed") else "awaiting"),
                             "status": scanner.get("subscription_status"),
                             "first_tick_count": scanner.get("first_tick_count", 0)},
        "tick_reception": {"state": live("fresh" if tick_age is not None and tick_age <= TICK_MAX_AGE_SECONDS
                                         and scanner.get("feed_healthy") else "not_fresh"),
                           "last_tick_age_seconds": tick_age},
        "symbol_freshness": {
            "state": live(
                "all_fresh" if fresh >= int(scanner.get("symbols") or 100) else
                "partial" if fresh > 0 else "no_fresh_symbols"
            ),
            "fresh": fresh, "stale": max(0, len(ages) - fresh),
            "never_seen": scanner.get("symbols_missing_count", 0),
            "expected": scanner.get("symbols", 0),
            "coverage_status": scanner.get("symbol_coverage_status"),
            "coverage_percent": scanner.get("symbol_coverage_percent"),
            "max_age_seconds": TICK_MAX_AGE_SECONDS,
        },
        "completed_candles": {"state": "processing" if (scanner.get("candles") or {}).get("completed") else "none_yet",
                              **(scanner.get("candles") or {})},
        "strategy_evaluation": {"state": "evaluating" if totals.get("engine_a_evaluations") else "none_yet",
                                "engine_a": totals.get("engine_a_evaluations", 0),
                                "engine_b": totals.get("engine_b_evaluations", 0),
                                "last_evaluation_at": (strategy.get("last_seen") or {}).get("engine_a_evaluations")},
        "signal_rejections": {"counters": totals, "last_seen": strategy.get("last_seen") or {},
                              "recent": (strategy.get("recent_rejections") or [])[-10:]},
        "telegram": {"state": telegram_state, **telegram, "outbox": outbox},
    }


@app.get("/health")
def health():
    # /health is diagnostic, not a market-readiness gate. It stays HTTP 200
    # so uptime monitors can read the explanation; inspect the JSON status.
    return jsonify(_health_diagnostics()), 200


@app.get("/status")
def status():
    full = _health_diagnostics()
    return jsonify({
        "status": full["status"], "healthy": full["healthy"], "market": full["market"],
        "scanner_ready": full["scanner_ready"],
        "components": {name: value.get("state", "see /diagnostics")
                       for name, value in full["components"].items() if name != "signal_rejections"},
    }), 200


@app.get("/diagnostics")
def diagnostics():
    full = _health_diagnostics()
    strategy = full.get("strategy") or {}
    return jsonify({
        "status": full["status"], "healthy": full["healthy"], "market": full["market"],
        "components": full["components"],
        "symbols_missing": full.get("symbols_missing", []),
        "symbol_last_tick_age_seconds": full.get("symbol_last_tick_age_seconds", {}),
        "symbol_tick_counts": full.get("symbol_tick_counts", {}),
        "recent_rejections": strategy.get("recent_rejections", []),
    }), 200


@app.get("/ready")
def ready():
    try:
        store = _store()
        try:
            lease_active = store.scanner_lease_active()
        finally:
            store.close()
        health_state = _scanner_health()
        ready_now = bool(lease_active and health_state["scanner_ready"])
        return jsonify({"ready": ready_now, "database_lease_active": lease_active,
                        **health_state}), (200 if ready_now else 503)
    except Exception:
        log.exception("Readiness check failed")
        return jsonify({"ready": False, "error": "Database unavailable"}), 503


@app.get("/login")
def login():
    cfg = Settings.from_env()
    configured = bool(cfg.client_id and cfg.kotak_mobile_number and cfg.kotak_ucc
                      and cfg.dhan_pin and cfg.dhan_totp_secret)
    return jsonify({
        "broker": "Kotak Neo",
        "authentication": "automatic_totp_mpin",
        "configured": configured,
        "message": (
            "Kotak Neo session generation is automatic using the registered TOTP seed and MPIN. "
            "Configure KOTAK_CONSUMER_KEY, KOTAK_MOBILE_NUMBER, KOTAK_UCC, KOTAK_MPIN and "
            "KOTAK_TOTP_SECRET in Render."
            if configured else
            "Configure the five KOTAK_* credentials in Render. Do not send secrets in chat."
        ),
        "orders_enabled": False,
    }), (200 if configured else 503)


@app.get("/auth/status")
def auth_status():
    cfg = Settings.from_env()
    configured = bool(cfg.client_id and cfg.kotak_mobile_number and cfg.kotak_ucc
                      and cfg.dhan_pin and cfg.dhan_totp_secret)
    try:
        store = _store()
        try:
            row = store.kotak_token_status()
        finally:
            store.close()
        if not row:
            return jsonify({
                "authenticated": False, "broker": "Kotak Neo",
                "totp_auth_configured": configured,
                "message": "No Kotak Neo session is stored yet; scanner will authenticate automatically.",
            })
        return jsonify({
            "authenticated": True, "broker": "Kotak Neo",
            "expires_at": row[0].isoformat(), "updated_at": row[1].isoformat(),
            "totp_auth_configured": configured,
        })
    except Exception:
        app.logger.exception("Kotak Neo auth status check failed")
        return jsonify({"authenticated": False, "error": "Database unavailable"}), 503
