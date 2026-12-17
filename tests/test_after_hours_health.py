from datetime import datetime, timedelta
from types import SimpleNamespace

import app as web_app


def test_market_clock_distinguishes_weekend_pre_and_post_market(monkeypatch):
    monkeypatch.setattr(web_app, "_holiday_set", lambda: set())

    weekend = web_app._market_clock(datetime(2026, 12, 19, 11, 0, tzinfo=web_app.IST))
    pre = web_app._market_clock(datetime(2026, 12, 16, 8, 55, tzinfo=web_app.IST))
    post = web_app._market_clock(datetime(2026, 12, 16, 15, 45, tzinfo=web_app.IST))

    assert weekend["reason"] == "weekend"
    assert pre["reason"] == "pre_market"
    assert post["reason"] == "post_market"
    assert not weekend["is_open"] and not pre["is_open"] and not post["is_open"]


def test_market_clock_recognizes_configured_nse_holiday(monkeypatch):
    holiday = datetime(2026, 12, 16, 12, 0, tzinfo=web_app.IST)
    monkeypatch.setattr(web_app, "_holiday_set", lambda: {holiday.date()})
    assert web_app._market_clock(holiday)["reason"] == "nse_holiday"


def test_health_reports_healthy_waiting_for_session(monkeypatch):
    now = datetime.now(web_app.IST)
    expiry = now + timedelta(days=1)

    class FakeConnection:
        def execute(self, query):
            return self

        def fetchone(self):
            return (1,)

    class FakePool:
        def connection(self):
            class Context:
                def __enter__(self):
                    return FakeConnection()

                def __exit__(self, *args):
                    return False
            return Context()

    class FakeStore:
        pool = FakePool()

        def scanner_lease_active(self):
            return True

        def kotak_token_status(self):
            return (expiry, now)

        def close(self):
            pass

    cfg = SimpleNamespace(database_url="configured", client_id="app", secret_key="secret", dhan_pin="test-mpin", dhan_totp_secret="test-seed", kotak_mobile_number="+919999999999", kotak_ucc="UCC123")
    monkeypatch.setattr(web_app.Settings, "from_env", lambda: cfg)
    monkeypatch.setattr(web_app, "_store", lambda: FakeStore())
    monkeypatch.setattr(web_app, "_market_clock", lambda: {
        "is_open": False, "reason": "post_market", "timezone": "Asia/Kolkata",
        "local_time": now.isoformat(),
    })
    monkeypatch.setattr(web_app, "_scanner_health", lambda: {
        "scanner_state": "waiting_for_session", "scanner_thread_alive": True,
        "scanner_ready": False, "last_heartbeat_age_seconds": 25.0,
        "last_tick_age_seconds": None, "tick_count": 0, "symbols": 0,
        "lease_active": True, "feed_connected": False, "last_error_type": None,
        "retry_in_seconds": None,
        "render_free_limitation": "scanner stops when the free web service sleeps",
    })

    result = web_app._health_diagnostics()
    assert result["status"] == "healthy_outside_market_hours"
    assert result["healthy"] is True
    assert result["checks"]["market_data_feed"]["status"] == "not_required_outside_market_hours"
    assert result["checks"]["scanner_lease"]["ok"] is True


def test_health_flags_missing_database_lease_as_degraded(monkeypatch):
    cfg = SimpleNamespace(database_url="configured", client_id="app", secret_key="secret",
                          dhan_pin="test-mpin", dhan_totp_secret="test-seedtest-seed", kotak_mobile_number="+919999999999", kotak_ucc="UCC123")

    class BrokenStore:
        def close(self):
            pass

        @property
        def pool(self):
            raise RuntimeError("database unavailable")

    monkeypatch.setattr(web_app.Settings, "from_env", lambda: cfg)
    monkeypatch.setattr(web_app, "_store", lambda: BrokenStore())
    monkeypatch.setattr(web_app, "_market_clock", lambda: {
        "is_open": False, "reason": "weekend", "timezone": "Asia/Kolkata",
        "local_time": datetime.now(web_app.IST).isoformat(),
    })
    monkeypatch.setattr(web_app, "_scanner_health", lambda: {
        "scanner_state": "waiting_for_session", "scanner_thread_alive": True,
        "scanner_ready": False, "last_heartbeat_age_seconds": 10.0,
        "last_tick_age_seconds": None, "tick_count": 0, "symbols": 0,
        "lease_active": True, "feed_connected": False, "last_error_type": None,
        "retry_in_seconds": None, "render_free_limitation": "free service may sleep",
    })

    result = web_app._health_diagnostics()
    assert result["status"] == "degraded"
    assert result["healthy"] is False
    assert result["checks"]["database"]["ok"] is False


def test_scanner_health_reports_partial_symbol_coverage_without_calling_it_complete(monkeypatch):
    from datetime import datetime, timezone

    now = datetime.now(timezone.utc).isoformat()
    class AliveThread:
        def is_alive(self):
            return True

    monkeypatch.setattr(web_app, "_scanner_thread", AliveThread())
    monkeypatch.setattr(web_app, "runtime_snapshot", lambda: {
        "state": "scanning",
        "last_heartbeat_at": now,
        "last_tick_at": now,
        "tick_count": 12,
        "symbols": 100,
        "symbols_seen": 1,
        "symbols_missing": [f"SYMBOL-{n}" for n in range(99)],
        "feed_connected": True,
        "feed_healthy": True,
        "subscription_status": "first_tick_received",
    })

    health = web_app._scanner_health()
    assert health["scanner_ready"] is True
    assert health["symbol_coverage_status"] == "partial"
    assert health["symbol_coverage_percent"] == 1.0
    assert health["symbols_seen"] == 1
    assert health["symbols"] == 100


def test_ping_returns_empty_204_without_response_body(monkeypatch):
    monkeypatch.setattr(web_app, "_ensure_scanner_started", lambda: None)
    response = web_app.app.test_client().get("/ping")
    assert response.status_code == 204
    assert response.data == b""
