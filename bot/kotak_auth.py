"""Kotak Neo v3 daily session manager. Never logs credentials or session tokens."""
from __future__ import annotations

import base64
import json
import logging
import re
import time
from datetime import datetime, timezone

import pyotp

log = logging.getLogger("nse-fno.kotak-auth")


def _jwt_expiry(token: str) -> datetime:
    parts = str(token).split(".")
    if len(parts) != 3:
        raise RuntimeError("Kotak returned a malformed session token")
    payload = parts[1] + "=" * (-len(parts[1]) % 4)
    claims = json.loads(base64.urlsafe_b64decode(payload.encode("ascii")))
    expiry = datetime.fromtimestamp(float(claims["exp"]), timezone.utc)
    if expiry <= datetime.now(timezone.utc):
        raise RuntimeError("Kotak returned an expired session token")
    return expiry


class KotakTokenManager:
    """Generate a fresh SDK session using Consumer Key + TOTP + MPIN."""

    def __init__(self, consumer_key, mobile_number, ucc, mpin, totp_secret,
                 store=None, client_factory=None):
        self.consumer_key = str(consumer_key or "").strip()
        self.mobile_number = str(mobile_number or "").strip()
        self.ucc = str(ucc or "").strip().upper()
        self.mpin = str(mpin or "").strip()
        self.totp_secret = str(totp_secret or "").replace(" ", "").strip()
        self.store = store
        self.client_factory = client_factory
        self.client = None
        self.token = None
        self.expires_at = None

    def configured(self):
        return all((self.consumer_key, self.mobile_number, self.ucc,
                    self.mpin, self.totp_secret))

    def ensure_session(self):
        if not self.configured():
            raise RuntimeError(
                "Set KOTAK_CONSUMER_KEY, KOTAK_MOBILE_NUMBER, KOTAK_UCC, "
                "KOTAK_MPIN and KOTAK_TOTP_SECRET in Render"
            )
        if not re.fullmatch("[A-Z0-9]+", self.ucc):
            raise RuntimeError(
                "KOTAK_UCC must contain only letters and numbers; copy the Client Code from Kotak Neo Profile"
            )
        if self.token and self.expires_at and (
            self.expires_at - datetime.now(timezone.utc)
        ).total_seconds() > 300:
            return self.token
        try:
            from neo_api_client import NeoAPI
            factory = self.client_factory or NeoAPI
            client = factory(consumer_key=self.consumer_key, environment="prod")
            totp = pyotp.TOTP(self.totp_secret)
            # Avoid submitting a code that is about to roll over.
            if totp.interval - (int(time.time()) % totp.interval) < 5:
                time.sleep(5)
            login = client.totp_login(
                mobile_number=self.mobile_number, ucc=self.ucc, totp=totp.now()
            )
            if not isinstance(login, dict) or not isinstance(login.get("data"), dict):
                raise RuntimeError("Kotak TOTP login returned an invalid response")
            if str(login["data"].get("status", "")).lower() != "success":
                raise RuntimeError("Kotak TOTP login was not successful")
            validated = client.totp_validate(mpin=self.mpin)
            data = validated.get("data") if isinstance(validated, dict) else None
            token = str((data or {}).get("token") or "").strip()
            if not data or str(data.get("status", "")).lower() != "success" or not token:
                raise RuntimeError("Kotak MPIN validation did not return a trade session")
            expiry = _jwt_expiry(token)
            self.client, self.token, self.expires_at = client, token, expiry
            if self.store is not None:
                # Reuse the existing token table; no schema reset or table rewrite.
                self.store.save_kotak_access_token(token, expiry)
            log.info("Kotak Neo session authenticated; expiry=%s", expiry.isoformat())
            return token
        except RuntimeError:
            raise
        except Exception as exc:
            raise RuntimeError(
                f"Kotak Neo authentication failed ({type(exc).__name__})"
            ) from None

    def ensure_token(self):
        return self.ensure_session()

    def get_client(self):
        if not self.token or not self.client:
            self.ensure_session()
        return self.client
