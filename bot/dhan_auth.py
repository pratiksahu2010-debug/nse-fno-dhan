"""DhanHQ daily token management using Dhan's documented PIN + TOTP endpoint.

Secrets must be configured only as Render environment variables. Never log or
return the PIN, TOTP secret, generated TOTP, or access token.
"""
from __future__ import annotations

import logging
import os
import time
from datetime import datetime, timezone, time as datetime_time, date as datetime_date
from zoneinfo import ZoneInfo

import pyotp
import requests

log = logging.getLogger("nse-fno.dhan-auth")
IST = ZoneInfo("Asia/Kolkata")
AUTH_URL = "https://auth.dhan.co/app/generateAccessToken"
PROFILE_URL = "https://api.dhan.co/v2/profile"


def _parse_expiry(value: str) -> datetime:
    stamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=IST)
    return stamp.astimezone(timezone.utc)


class DhanTokenManager:
    """Obtain a 24-hour Dhan token without a daily browser login.

    This uses Dhan's documented API token endpoint, which requires TOTP to be
    enabled on the account. It does not automate the browser OAuth flow.
    """
    def __init__(self, client_id: str, pin: str, totp_secret: str, store,
                 session=None, refresh_before_seconds: int = 900):
        self.client_id = str(client_id or "").strip()
        self.pin = str(pin or "").strip()
        self.totp_secret = str(totp_secret or "").strip().replace(" ", "")
        self.store = store
        self.session = session or requests.Session()
        self.refresh_before_seconds = int(refresh_before_seconds)

    def configured(self) -> bool:
        return bool(self.client_id and self.pin and self.totp_secret)

    def _profile_check(self, token: str) -> dict:
        response = self.session.get(
            PROFILE_URL,
            headers={"access-token": token, "dhanClientId": self.client_id},
            timeout=15,
        )
        if response.status_code != 200:
            raise RuntimeError(f"Dhan profile validation failed (HTTP {response.status_code})")
        body = response.json()
        if not isinstance(body, dict):
            raise RuntimeError("Dhan profile returned an invalid response")
        data_plan = str(body.get("dataPlan") or "").strip().lower()
        data_validity = body.get("dataValidity")
        if data_plan not in {"active", "true", "1"}:
            raise RuntimeError("Dhan Data API plan is not active; activate the Data API subscription")
        if not data_validity:
            raise RuntimeError("Dhan profile did not confirm Data API validity")
        try:
            validity_text = str(data_validity).strip()
            if len(validity_text) == 10:
                validity = datetime.combine(datetime_date.fromisoformat(validity_text),
                                            datetime_time(23, 59, 59), tzinfo=IST)
            else:
                validity = datetime.fromisoformat(validity_text.replace("Z", "+00:00"))
            if validity.tzinfo is None:
                validity = validity.replace(tzinfo=IST)
            validity = validity.astimezone(timezone.utc)
            if validity <= datetime.now(timezone.utc):
                raise RuntimeError("Dhan Data API subscription has expired")
        except ValueError as exc:
            raise RuntimeError("Dhan profile returned an unparseable Data API validity") from exc
        return {
            "data_plan": body.get("dataPlan"),
            "data_validity": data_validity,
            "data_valid_until": validity,
            "active_segment": body.get("activeSegment"),
        }

    def _generate(self) -> tuple[str, datetime, dict]:
        if not self.configured():
            raise RuntimeError("Set DHAN_CLIENT_ID, DHAN_PIN and DHAN_TOTP_SECRET in Render")
        try:
            totp = pyotp.TOTP(self.totp_secret)
            # Avoid generating a code in the final few seconds of its validity.
            if totp.interval - (int(time.time()) % totp.interval) < 5:
                time.sleep(5)
            code = totp.now()
            response = self.session.post(
                AUTH_URL,
                params={"dhanClientId": self.client_id, "pin": self.pin, "totp": code},
                timeout=20,
            )
        except requests.RequestException as exc:
            raise RuntimeError(f"Dhan token endpoint unavailable ({type(exc).__name__})") from None
        if response.status_code != 200:
            # Do not include response URL or request params: they contain credentials.
            raise RuntimeError(f"Dhan token generation rejected (HTTP {response.status_code})")
        try:
            body = response.json()
            token = str(body.get("accessToken") or "").strip()
            expiry = _parse_expiry(body.get("expiryTime"))
        except (ValueError, TypeError, AttributeError, KeyError):
            raise RuntimeError("Dhan token endpoint returned an invalid response") from None
        if not token or expiry <= datetime.now(timezone.utc):
            raise RuntimeError("Dhan returned an empty or already-expired token")
        profile = self._profile_check(token)
        return token, expiry, profile

    def ensure_token(self) -> str:
        current = self.store.get_dhan_access_token()
        status = self.store.dhan_token_health()
        if current and status:
            expires_at = status[0]
            if expires_at.tzinfo is None:
                expires_at = expires_at.replace(tzinfo=timezone.utc)
            remaining = (expires_at - datetime.now(timezone.utc)).total_seconds()
            if remaining > self.refresh_before_seconds:
                return current

        token, expiry, profile = self._generate()
        self.store.save_dhan_access_token(token, expiry, profile['data_valid_until'])
        log.info("Dhan token generated and profile validated; expires_at=%s data_plan=%s",
                 expiry.isoformat(), profile.get("data_plan"))
        return token
