"""Process-local scanner health state; contains no credentials or trading secrets."""
from copy import deepcopy
from datetime import datetime, timezone
from threading import RLock

_lock = RLock()
_state = {
    "state": "stopped",
    "updated_at": None,
    "last_heartbeat_at": None,
    "last_tick_at": None,
    "tick_count": 0,
    "symbols": 0,
    "symbols_seen": 0,
    "symbols_missing": [],
    "symbol_tick_counts": {},
    "symbol_last_tick_epoch": {},
    "subscription_ack_count": 0,
    "subscription_ack_status": None,
    "lease_active": False,
    "feed_connected": False,
    "last_error_type": None,
    "retry_in_seconds": None,
    "next_retry_at": None,
    "rate_limit": None,
    "universe": None,
    "feed": {},
    "feed_healthy": None,
    "candles": {},
    "strategy": {},
    "telegram": {},
}


def update_runtime(**values):
    now = datetime.now(timezone.utc).isoformat()
    with _lock:
        _state.update(values)
        _state["updated_at"] = now


def runtime_snapshot():
    with _lock:
        return deepcopy(_state)
