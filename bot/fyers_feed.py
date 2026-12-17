import asyncio
import logging
import threading
import time

log = logging.getLogger(__name__)


class FyersFeed:
    """FYERS full SymbolUpdate adapter with bounded handoff and symbol coverage."""

    def __init__(self, client_id, token, symbols, queue, max_pending_callbacks=32768):
        self.client_id, self.token = client_id, token
        self.symbols, self.queue = list(symbols), queue
        self._expected_symbols = set(self.symbols)
        self.socket = None
        self.loop = None
        self.connected = threading.Event()
        self.subscription_requested = threading.Event()
        self.dropped_ticks = 0
        self.tick_count = 0
        self.last_tick_monotonic = None
        self.last_tick_epoch = None
        self.subscription_ack_count = 0
        self.subscription_ack_status = None
        self.subscription_error = None
        self.subscription_ok_epoch = None      # ack time on the current connection
        self.last_subscription_ok_epoch = None  # most recent ack on any connection
        self.reconnect_count = 0
        self.last_disconnect_reason = None
        self._generation = 0
        self._symbol_tick_counts = {}
        self._symbol_last_tick_epoch = {}
        self._unexpected_symbols = set()
        self._metrics_lock = threading.Lock()
        # call_soon_threadsafe itself queues callbacks on the event loop. Bound
        # those callbacks too; a bounded asyncio.Queue alone is not sufficient.
        self._pending_callbacks = threading.BoundedSemaphore(
            max(1, int(max_pending_callbacks))
        )

    @staticmethod
    def _market_ticks(message):
        items = message if isinstance(message, list) else [message]
        return [
            item for item in items
            if isinstance(item, dict)
            and (item.get("type") in (None, "sf", "if"))
            and (item.get("symbol") or item.get("symbol_name"))
            and (item.get("ltp") is not None or item.get("last_traded_price") is not None)
        ]

    @classmethod
    def _market_tick_count(cls, message):
        return len(cls._market_ticks(message))

    def _record_dropped(self, count=1):
        with self._metrics_lock:
            self.dropped_ticks += count
            dropped = self.dropped_ticks
        if dropped == count or dropped % 1000 == 0:
            log.error("FYERS tick handoff overloaded; dropped_ticks=%d", dropped)

    def _record_subscription_message(self, message):
        items = message if isinstance(message, list) else [message]
        for item in items:
            if not isinstance(item, dict) or item.get("type") != "sub":
                continue
            status = str(item.get("s") or "").lower()
            code = item.get("code")
            code_ok = code is None or str(code) in {"200", "0"}
            accepted = status == "ok" and code_ok
            if not status and code is not None:
                accepted = str(code) in {"200", "0"}
            with self._metrics_lock:
                self.subscription_ack_count += 1
                self.subscription_ack_status = "ok" if accepted else (status or (str(code) if code is not None else "received"))
                if accepted:
                    self.subscription_ok_epoch = time.time()
                    self.last_subscription_ok_epoch = self.subscription_ok_epoch
                if not accepted and (status == "error" or code is not None):
                    self.subscription_error = str(item.get("message") or item.get("code") or "subscription rejected")

    def metrics(self):
        with self._metrics_lock:
            observed = sorted(self._symbol_tick_counts)
            missing = sorted(self._expected_symbols - set(observed))
            return {
                "tick_count": self.tick_count,
                "last_tick_monotonic": self.last_tick_monotonic,
                "last_tick_epoch": self.last_tick_epoch,
                "dropped_ticks": self.dropped_ticks,
                "queue_size": self.queue.qsize(),
                "expected_symbols": len(self._expected_symbols),
                "symbols_seen": len(observed),
                "symbols_missing": missing,
                "symbol_tick_counts": dict(self._symbol_tick_counts),
                "symbol_last_tick_epoch": dict(self._symbol_last_tick_epoch),
                "unexpected_symbols": sorted(self._unexpected_symbols),
                "subscription_requested": self.subscription_requested.is_set(),
                "subscription_ack_count": self.subscription_ack_count,
                "subscription_ack_status": self.subscription_ack_status,
                "subscription_error": self.subscription_error,
                "subscription_ok_epoch": self.subscription_ok_epoch,
                "last_subscription_ok_epoch": self.last_subscription_ok_epoch,
                "reconnect_count": self.reconnect_count,
                "last_disconnect_reason": self.last_disconnect_reason,
            }

    def is_healthy(self, max_tick_age=120, now=None):
        """Connected, acknowledged on THIS connection, and ticking since that ack."""
        now = time.time() if now is None else now
        with self._metrics_lock:
            return bool(
                self.connected.is_set() and self.subscription_ack_status == "ok"
                and not self.subscription_error
                and self.subscription_ok_epoch is not None
                and self.last_tick_epoch is not None
                and self.last_tick_epoch >= self.subscription_ok_epoch
                and now - self.last_tick_epoch <= max_tick_age
            )

    def on_message(self, message):
        self._record_subscription_message(message)
        ticks = self._market_ticks(message)
        tick_count = len(ticks)
        if tick_count:
            received_at = time.time()
            with self._metrics_lock:
                self.tick_count += tick_count
                self.last_tick_monotonic = time.monotonic()
                self.last_tick_epoch = received_at
                for tick in ticks:
                    symbol = tick.get("symbol") or tick.get("symbol_name")
                    self._symbol_tick_counts[symbol] = self._symbol_tick_counts.get(symbol, 0) + 1
                    self._symbol_last_tick_epoch[symbol] = received_at
                    if symbol not in self._expected_symbols:
                        self._unexpected_symbols.add(symbol)
        loop = self.loop
        if loop is None or loop.is_closed():
            return
        if not self._pending_callbacks.acquire(blocking=False):
            self._record_dropped(max(1, tick_count))
            return
        try:
            loop.call_soon_threadsafe(self._put, message)
        except RuntimeError:
            self._pending_callbacks.release()
            self._record_dropped(max(1, tick_count))

    def _put(self, message):
        try:
            self.queue.put_nowait(message)
        except asyncio.QueueFull:
            self._record_dropped(max(1, self._market_tick_count(message)))
        finally:
            self._pending_callbacks.release()

    def start(self, loop):
        from fyers_apiv3.FyersWebsocket import data_ws
        self.loop = loop
        generation = self._generation

        def current(handler):
            def callback(*args):
                # Late callbacks from a replaced socket must not touch new state.
                if generation == self._generation:
                    handler(*args)
            return callback

        # SDK auto-reconnect is off: the scanner owns reconnection and its backoff.
        self.socket = data_ws.FyersDataSocket(
            access_token=f"{self.client_id}:{self.token}", log_path="",
            litemode=False, write_to_file=False, reconnect=False,
            on_connect=current(self.on_connect), on_close=current(self.on_close),
            on_error=current(self.on_error), on_message=current(self.on_message),
        )
        threading.Thread(target=self._connect, args=(self.socket, generation),
                         name="fyers-data-socket", daemon=True).start()

    def _connect(self, socket, generation):
        try:
            socket.connect()
        except Exception as exc:
            if generation == self._generation:
                self.on_error(f"{type(exc).__name__}: {exc}")

    def restart(self, loop):
        """Replace the connection. Dropped-tick count is deliberately NOT reset."""
        self._generation += 1
        self.stop()
        self.subscription_requested.clear()
        with self._metrics_lock:
            self.reconnect_count += 1
            self.subscription_ack_count = 0
            self.subscription_ack_status = None
            self.subscription_error = None
            self.subscription_ok_epoch = None
            self.last_tick_monotonic = None
            self.last_tick_epoch = None
            self._symbol_tick_counts = {}
            self._symbol_last_tick_epoch = {}
            self._unexpected_symbols = set()
        self.start(loop)

    def on_connect(self):
        try:
            with self._metrics_lock:
                self.subscription_ack_count = 0
                self.subscription_ack_status = None
                self.subscription_error = None
                self.subscription_ok_epoch = None
            # FYERS requires subscription from the on-connect callback.
            self.socket.subscribe(symbols=self.symbols, data_type="SymbolUpdate")
            self.subscription_requested.set()
            self.connected.set()
            log.info("FYERS connected; SymbolUpdate subscription requested for %d symbols", len(self.symbols))
            self.socket.keep_running()
        except Exception as exc:
            self.connected.clear()
            with self._metrics_lock:
                self.subscription_error = type(exc).__name__
            log.exception("FYERS subscription failed")

    def on_close(self, message):
        self.connected.clear()
        with self._metrics_lock:
            self.last_disconnect_reason = f"closed: {self._safe(message)}"
        log.warning("FYERS WebSocket closed: %s", self._safe(message))

    def on_error(self, message):
        self.connected.clear()
        with self._metrics_lock:
            self.subscription_error = self._safe(message)
            self.last_disconnect_reason = f"error: {self.subscription_error}"
        log.error("FYERS WebSocket error: %s", self._safe(message))

    def _safe(self, message):
        text = str(message)
        if self.token:
            text = text.replace(str(self.token), "***")
        return text[:240]

    def stop(self):
        self.connected.clear()
        if self.socket is not None:
            close = getattr(self.socket, "close_connection", None)
            if callable(close):
                try:
                    close()
                except Exception:
                    log.exception("Error closing FYERS WebSocket")
