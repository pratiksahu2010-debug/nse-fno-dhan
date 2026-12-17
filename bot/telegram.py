import requests


class Telegram:
    def __init__(self, token, chat):
        self.token, self.chat = token, chat
        self.session = requests.Session()

    def verify(self):
        """Check token and chat with read-only calls (getMe/getChat). Sends no message."""
        if not self.token or not self.chat:
            return {"ok": False, "error": "TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID is not set"}
        for method, params in (("getMe", {}), ("getChat", {"chat_id": self.chat})):
            try:
                response = self.session.get(
                    f"https://api.telegram.org/bot{self.token}/{method}", params=params, timeout=10)
                payload = response.json()
            except (requests.RequestException, ValueError):
                return {"ok": False, "error": f"{method}: transport failure (details redacted)"}
            if not payload.get("ok"):
                return {"ok": False, "error": f"{method}: {payload.get('description', 'rejected')}"}
        return {"ok": True, "error": None}

    def send(self, signal):
        if not self.token or not self.chat:
            raise RuntimeError("Telegram credentials are not configured")
        side = "BUY CALL" if signal["direction"] == "LONG" else "BUY PUT"
        plan = signal.get("risk_plan") or {}
        option = signal.get("option") or {}
        lines = [
            "NSE F&O — LIQUIDITY SWEEP SIGNAL",
            f"Signal: {side}",
            f"Underlying: {signal['symbol']}",
            f"Engine: {signal['engine']} | 5M | Score: {signal['score']}/100 ({signal['grade']})",
            f"Underlying entry: {signal['entry']:.2f}",
            f"Level: {signal['level']:.2f}",
        ]
        if option:
            lines.extend([
                f"Option: {option['symbol']} ({option['option_type']})",
                f"Expiry: {option['expiry']} | Strike: {option['strike']:.2f} | Lot: {option['lot_size']}",
                f"Option bid/ask: {option['bid']:.2f}/{option['ask']:.2f} | LTP: {option['ltp']:.2f}",
            ])
        if plan:
            lines.extend([
                f"Underlying SL: {plan['stop']:.2f}",
                f"Underlying T1/T2: {plan['t1']:.2f} / {plan['t2']:.2f}",
                f"Underlying risk: {plan['risk']:.2f}",
            ])
        lines.extend([f"Time: {signal['time']}", "Signal only. No orders are placed."])
        try:
            response = self.session.post(
                f"https://api.telegram.org/bot{self.token}/sendMessage",
                json={"chat_id": self.chat, "text": "\n".join(lines)},
                timeout=12,
            )
            response.raise_for_status()
            payload = response.json()
        except requests.RequestException:
            # requests exceptions include the full URL, which contains the bot token.
            raise RuntimeError("Telegram transport failure (details redacted)") from None
        if not payload.get("ok"):
            raise RuntimeError(f"Telegram rejected message: {payload.get('description', 'unknown error')}")
        return True
