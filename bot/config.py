from dataclasses import dataclass
import os


def _env_bool(name, default=False):
    value = os.getenv(name, str(default)).strip().lower()
    if value in {"1", "true", "yes", "on"}:
        return True
    if value in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"{name} must be a boolean value")


@dataclass(frozen=True)
class Settings:
    # Compatibility aliases retained for the existing scanner's public config shape.
    client_id: str
    secret_key: str
    dhan_pin: str
    dhan_totp_secret: str
    kotak_mobile_number: str
    kotak_ucc: str
    symbols: tuple[str, ...]
    subscription_limit: int
    database_url: str
    telegram_token: str
    telegram_chat_id: str
    min_score: int = 75
    min_adx_full: float = 20.0
    min_adx_partial: float = 15.0
    min_rr: float = 2.0
    max_extension_atr: float = 0.50
    dry_run: bool = True
    enable_telegram_alerts: bool = False

    @classmethod
    def from_env(cls):
        symbols = tuple(x.strip() for x in os.getenv("KOTAK_SYMBOLS", os.getenv("DHAN_SYMBOLS", "")).split(",") if x.strip())
        limit = int(os.getenv("KOTAK_SUBSCRIPTION_LIMIT", os.getenv("DHAN_SUBSCRIPTION_LIMIT", "100")))
        if limit < 1:
            raise ValueError("KOTAK_SUBSCRIPTION_LIMIT must be positive")
        if symbols and len(symbols) > limit:
            raise ValueError(f"{len(symbols)} symbols exceed KOTAK_SUBSCRIPTION_LIMIT {limit}")
        if len(set(symbols)) != len(symbols):
            raise ValueError("Duplicate KOTAK_SYMBOLS")
        min_score = int(os.getenv("MIN_ENGINE_SCORE", "75"))
        min_rr = float(os.getenv("MIN_RR", "2"))
        max_extension = float(os.getenv("MAX_ENTRY_EXTENSION_ATR", "0.5"))
        min_adx_full = float(os.getenv("MIN_ADX_FULL_SCORE", "20"))
        min_adx_partial = float(os.getenv("MIN_ADX_PARTIAL_SCORE", "15"))
        if not 0 <= min_score <= 100:
            raise ValueError("MIN_ENGINE_SCORE must be between 0 and 100")
        if min_rr <= 0 or max_extension <= 0:
            raise ValueError("MIN_RR and MAX_ENTRY_EXTENSION_ATR must be positive")
        if not 0 <= min_adx_partial <= min_adx_full <= 100:
            raise ValueError("MIN_ADX_PARTIAL_SCORE must be <= MIN_ADX_FULL_SCORE, both 0..100")
        consumer_key = os.getenv("KOTAK_CONSUMER_KEY", os.getenv("DHAN_CLIENT_ID", "")).strip()
        mpin = os.getenv("KOTAK_MPIN", os.getenv("DHAN_PIN", "")).strip()
        return cls(
            client_id=consumer_key,
            secret_key=mpin,
            dhan_pin=mpin,
            dhan_totp_secret=os.getenv("KOTAK_TOTP_SECRET", os.getenv("DHAN_TOTP_SECRET", "")).strip(),
            kotak_mobile_number=os.getenv("KOTAK_MOBILE_NUMBER", "").strip(),
            kotak_ucc=os.getenv("KOTAK_UCC", "").strip(),
            symbols=symbols,
            subscription_limit=limit,
            database_url=os.getenv("DATABASE_URL", "").strip(),
            telegram_token=os.getenv("TELEGRAM_BOT_TOKEN", "").strip(),
            telegram_chat_id=os.getenv("TELEGRAM_CHAT_ID", "").strip(),
            min_score=min_score,
            min_adx_full=min_adx_full,
            min_adx_partial=min_adx_partial,
            min_rr=min_rr,
            max_extension_atr=max_extension,
            dry_run=_env_bool("DRY_RUN", True),
            enable_telegram_alerts=_env_bool("ENABLE_TELEGRAM_ALERTS", False),
        )
