"""Bounded DhanHQ MarketFeed adapter using the official DhanHQ Python SDK."""
from __future__ import annotations

import asyncio
from datetime import datetime, time as clock_time, timezone
import logging
import threading
import time

log = logging.getLogger("nse-fno.dhan-feed")


class DhanFeed:
    """Translate Dhan Full packets to the normalized tick schema used by CandleBuilder.

    Dhan's feed does not expose a separate subscription ACK packet in the SDK.
    We report subscription_sent on connect and first_tick_received only after
    receiving a real instrument packet; health never invents an ACK.
    """
    def __init__(self, client_id, token, instruments, queue, max_pending_callbacks=32768):
        self.client_id, self.token = str(client_id), str(token)
        self.instruments = list(instruments)
        self.queue = queue
        # Dhan SDK normalizes packet exchange codes to names such as NSE_EQ/IDX_I.
        self.symbol_by_id = {
            (str(item["exchange_segment"]), str(item["security_id"])): item["symbol"]
            for item in self.instruments
        }
        self.connected = threading.Event()
        self.subscription_requested = threading.Event()
        self.subscription_ack_count = 0
        self.subscription_ack_status = None
        self.subscription_error = None
        self.dropped_ticks = 0
        self.tick_count = 0
        self.last_tick_monotonic = None
        self.last_tick_epoch = None
        self.last_subscription_ok_epoch = None
        self.reconnect_count = 0
        self.last_disconnect_reason = None
        self._symbol_tick_counts = {}
        self._symbol_last_tick_epoch = {}
        self._unexpected_symbols = set()
        self._lock = threading.Lock()
        self._pending = threading.BoundedSemaphore(max(1, int(max_pending_callbacks)))
        self._loop = None
        self._sdk = None
        self._thread = None
        self._stopping = threading.Event()

    @staticmethod
    def _utc_epoch(ltt):
        if isinstance(ltt, (int, float)):
            return float(ltt) / 1000 if float(ltt) > 10_000_000_000 else float(ltt)
        value = str(ltt).strip()
        # Current Dhan SDK v2 emits full UTC datetimes; older packet parsers
        # may emit HH:MM:SS only. Support both without guessing the timezone.
        try:
            stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
            return stamp.astimezone(timezone.utc).timestamp()
        except ValueError:
            parsed = datetime.strptime(value, "%H:%M:%S").time()
            stamp = datetime.combine(datetime.now(timezone.utc).date(), parsed,
                                     tzinfo=timezone.utc)
            return stamp.timestamp()

    def _on_connect(self, *_):
        self.connected.set()
        self.subscription_requested.set()
        with self._lock:
            self.subscription_ack_status = "subscription_sent"
            self.subscription_ack_count = 0
            self.subscription_error = None
            self.last_subscription_ok_epoch = None
            self._symbol_tick_counts = {}
            self._symbol_last_tick_epoch = {}
            self._unexpected_symbols = set()
        log.info("Dhan WebSocket connected; Full-mode subscription sent for %d instruments",
                 len(self.instruments))

    def _on_close(self, *_):
        self.connected.clear()
        self.last_disconnect_reason = "Dhan WebSocket closed"

    def _on_error(self, *args):
        self.connected.clear()
        message = args[-1] if args else "Dhan WebSocket error"
        safe = str(message).replace(self.token, "[REDACTED]").replace(self.client_id, "[CLIENT]").replace("\n", " ")[:200]
        self.subscription_error = safe
        self.last_disconnect_reason = safe
        log.error("Dhan WebSocket error: %s", safe)

    def _normalize(self, packet):
        if not isinstance(packet, dict):
            if isinstance(packet, str) and packet.startswith("Disconnected:"):
                self._on_error(packet)
            return None
        if packet.get("type") not in {"Full Data", "Quote Data", "Ticker Data"}:
            return None
        security_id = packet.get("security_id")
        segment = packet.get("exchange_segment")
        symbol = self.symbol_by_id.get((str(segment), str(security_id)))
        if not symbol:
            with self._lock:
                self._unexpected_symbols.add(f"{segment}:{security_id}")
            return None
        price = packet.get("LTP")
        ltt = packet.get("LTT")
        if price is None or ltt is None:
            return None
        epoch = self._utc_epoch(ltt)
        volume = packet.get("volume")
        if volume is None:
            volume = packet.get("vol_traded_today")
        return {
            "type": "sf", "symbol": symbol, "ltp": float(price),
            "volume": float(volume) if volume is not None else None,
            "timestamp": epoch, "exch_feed_time": epoch,
        }

    def _on_message(self, *_args):
        packet = _args[-1] if _args else None
        tick = self._normalize(packet)
        if tick is None:
            return
        exchange_tick_epoch = float(tick["timestamp"])
        with self._lock:
            self.tick_count += 1
            # Freshness is based on exchange LTT, not merely packet receipt time.
            self.last_tick_epoch = exchange_tick_epoch
            self.last_tick_monotonic = time.monotonic()
            symbol = tick["symbol"]
            self._symbol_tick_counts[symbol] = self._symbol_tick_counts.get(symbol, 0) + 1
            self._symbol_last_tick_epoch[symbol] = exchange_tick_epoch
            if self.subscription_ack_count == 0:
                self.last_subscription_ok_epoch = exchange_tick_epoch
            self.subscription_ack_status = "first_tick_received"
            self.subscription_ack_count = 1
        if self._loop is None or self._loop.is_closed():
            self._record_drop()
            return
        if not self._pending.acquire(blocking=False):
            self._record_drop()
            return
        try:
            self._loop.call_soon_threadsafe(self._put, tick)
        except RuntimeError:
            self._pending.release()
            self._record_drop()

    def _put(self, tick):
        try:
            self.queue.put_nowait(tick)
        except asyncio.QueueFull:
            self._record_drop()
        finally:
            self._pending.release()

    def _record_drop(self):
        with self._lock:
            self.dropped_ticks += 1
            count = self.dropped_ticks
        if count == 1 or count % 1000 == 0:
            log.error("Dhan tick handoff overloaded; dropped_ticks=%d", count)

    def metrics(self):
        with self._lock:
            observed = sorted(self._symbol_tick_counts)
            expected = {item["symbol"] for item in self.instruments}
            return {
                "tick_count": self.tick_count, "last_tick_monotonic": self.last_tick_monotonic,
                "last_tick_epoch": self.last_tick_epoch, "last_subscription_ok_epoch": self.last_subscription_ok_epoch,
                "dropped_ticks": self.dropped_ticks,
                "queue_size": self.queue.qsize(), "expected_symbols": len(expected),
                "symbols_seen": len(observed), "symbols_missing": sorted(expected - set(observed)),
                "symbol_tick_counts": dict(self._symbol_tick_counts),
                "symbol_last_tick_epoch": dict(self._symbol_last_tick_epoch),
                "unexpected_symbols": sorted(self._unexpected_symbols),
                "subscription_requested": self.subscription_requested.is_set(),
                "subscription_ack_count": self.subscription_ack_count,
                "subscription_ack_status": self.subscription_ack_status,
                "first_tick_count": self.subscription_ack_count,
                "subscription_status": self.subscription_ack_status,
                "first_tick_epoch": self.last_subscription_ok_epoch,
                "subscription_error": self.subscription_error,
                "reconnect_count": self.reconnect_count,
                "last_disconnect_reason": self.last_disconnect_reason,
            }

    def is_healthy(self, max_tick_age=120, now=None):
        now = time.time() if now is None else now
        with self._lock:
            return bool(self.connected.is_set() and self.subscription_ack_status == "first_tick_received"
                        and self.last_tick_epoch is not None and now - self.last_tick_epoch <= max_tick_age
                        and self.dropped_ticks == 0)

    def start(self, loop):
        self._loop = loop
        self._stopping.clear()
        def runner():
            # Construct the SDK's private asyncio loop inside this worker thread;
            # its constructor calls asyncio.set_event_loop().
            try:
                if self._stopping.is_set():
                    return
                from dhanhq import DhanContext, MarketFeed
                context = DhanContext(self.client_id, self.token)
                if self._stopping.is_set():
                    return
                tuples = [
                    (item["exchange_code"], str(item["security_id"]),
                     MarketFeed.Ticker if int(item["exchange_code"]) == 0 else MarketFeed.Full)
                    for item in self.instruments
                ]
                self._sdk = MarketFeed(
                    context, tuples, version="v2",
                    on_connect=self._on_connect, on_message=self._on_message,
                    on_close=self._on_close, on_error=self._on_error,
                )
                self._sdk.run()
            except Exception as exc:
                self._on_error(exc)
            finally:
                self.connected.clear()
        self._thread = threading.Thread(target=runner, name="dhan-market-feed", daemon=True)
        self._thread.start()

    def restart(self, loop):
        self.stop()
        self.reconnect_count += 1
        self.subscription_requested.clear()
        self.subscription_ack_status = None
        self.subscription_ack_count = 0
        self.subscription_error = None
        self._symbol_tick_counts = {}
        self._symbol_last_tick_epoch = {}
        self._unexpected_symbols = set()
        self.start(loop)

    def stop(self):
        self._stopping.set()
        self.connected.clear()
        sdk = self._sdk
        if sdk is not None:
            try:
                sdk.close_connection()
            except Exception:
                log.exception("Failed to close Dhan WebSocket")
        if self._thread and self._thread.is_alive() and self._thread is not threading.current_thread():
            self._thread.join(timeout=5)
