from types import SimpleNamespace

import app as web_app


def test_login_page_reports_automatic_kotak_auth(monkeypatch):
    monkeypatch.setattr(web_app, "_ensure_scanner_started", lambda: None)
    monkeypatch.setattr(web_app.Settings, "from_env", lambda: SimpleNamespace(
        client_id="dhan-client", secret_key="test-mpin", dhan_pin="test-mpin",
        dhan_totp_secret="test-seed", kotak_mobile_number="+91-test", kotak_ucc="UCC-TEST", kotak_mobile_number="+919999999999",
        kotak_ucc="UCC123"
    ))
    response = web_app.app.test_client().get("/login")
    assert response.status_code == 200
    payload = response.get_json()
    assert payload["broker"] == "Kotak Neo"
    assert payload["authentication"] == "automatic_totp_mpin"
    assert payload["orders_enabled"] is False


def test_login_page_requires_kotak_auth_environment(monkeypatch):
    monkeypatch.setattr(web_app, "_ensure_scanner_started", lambda: None)
    monkeypatch.setattr(web_app.Settings, "from_env", lambda: SimpleNamespace(
        client_id="", secret_key="", dhan_pin="", dhan_totp_secret="", kotak_mobile_number="", kotak_ucc="",
        kotak_mobile_number="", kotak_ucc=""
    ))
    response = web_app.app.test_client().get("/login")
    assert response.status_code == 503
    assert response.get_json()["configured"] is False


def test_auth_status_reports_no_token_without_exposing_secrets(monkeypatch):
    monkeypatch.setattr(web_app, "_ensure_scanner_started", lambda: None)
    monkeypatch.setattr(web_app.Settings, "from_env", lambda: SimpleNamespace(
        client_id="dhan-client", secret_key="test-mpin", dhan_pin="test-mpin",
        dhan_totp_secret="test-seed"
    ))

    class FakeStore:
        def kotak_token_status(self):
            return None
        def close(self):
            pass

    monkeypatch.setattr(web_app, "_store", lambda: FakeStore())
    response = web_app.app.test_client().get("/auth/status")
    assert response.status_code == 200
    payload = response.get_json()
    assert payload["authenticated"] is False
    assert payload["totp_auth_configured"] is True
    assert "access_token" not in payload
    assert "totp_secret" not in payload
