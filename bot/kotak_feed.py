"""Kotak Neo v3 async SFeed bridged to the scanner's bounded asyncio queue."""
from __future__ import annotations

import asyncio
import logging
import threading
import time
from datetime import datetime, timezone

log = logging.getLogger("nse-fno.kotak-feed")


class KotakFeed:
    def __init__(self, client, instruments, queue, max_pending_callbacks=32768):
        self.client = client
        self.instruments = list(instruments)
        self.queue = queue
        self._symbol_by_token = {str(x["security_id"]): x["symbol"] for x in self.instruments}
        # Kotak accepts both numeric cash-master tokens and display names for indices.
        for item in self.instruments:
            if item.get("instrument_type") == "INDEX":
                underlying = str(item.get("underlying", "")).upper()
                aliases = {
                    "NIFTY": ("Nifty 50", "NIFTY 50"),
                    "BANKNIFTY": ("Nifty Bank", "NIFTY BANK"),
                }.get(underlying, ())
                for alias in aliases:
                    self._symbol_by_token[alias] = item["symbol"]
        self._expected_symbols = {x["symbol"] for x in self.instruments}
        self.connected = threading.Event()
        self.subscription_requested = threading.Event()
        self.subscription_ack_count = 0
        self.subscription_ack_status = None
        self.first_tick_count = 0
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
        self._feed_loop = None
        self._feed_task = None
        self._thread = None
        self._stop = threading.Event()
        self._ws = None

    @staticmethod
    def _epoch(value):
        if isinstance(value, (int, float)):
            return float(value) / 1000 if float(value) > 10_000_000_000 else float(value)
        stamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=timezone.utc)
        return stamp.timestamp()

    def _record_drop(self):
        with self._lock:
            self.dropped_ticks += 1
            count = self.dropped_ticks
        if count == 1 or count % 1000 == 0:
            log.error("Kotak SFeed queue overloaded; dropped_ticks=%d", count)

    def _put(self, tick):
        try:
            self.queue.put_nowait(tick)
        except asyncio.QueueFull:
            self._record_drop()
        finally:
            self._pending.release()

    async def _consume(self):
        from neo_api_client.websocket.feed import WsToken, SFeedScrip, SFeedScripLite, SFeedIndex
        stock_tokens = []
        index_tokens = []
        index_names = {
            "NIFTY": "Nifty 50",
            "BANKNIFTY": "Nifty Bank",
        }
        for item in self.instruments:
            segment = str(item.get("exchange_segment") or "nse_cm")
            if str(item.get("instrument_type", "")).upper() == "INDEX":
                underlying = str(item.get("underlying") or "").upper()
                index_name = index_names.get(underlying)
                if not index_name:
                    raise RuntimeError(
                        f"Unsupported Kotak index subscription for {item.get('symbol')}: "
                        f"underlying={underlying or 'missing'}"
                    )
                index_tokens.append(WsToken(segment, index_name))
            else:
                stock_tokens.append(WsToken(segment, str(item["security_id"])))
        async with self.client.create_websocket() as ws:
            self._ws = ws
            self.connected.set()
            # SFeed batches all tokens in one frame; 100 is below the 3,000-token cap.
            if stock_tokens:
                await ws.subscribe_scrips(stock_tokens)
            if index_tokens:
                # Kotak SFeed has a distinct subscribeIndices event and SFeedIndex
                # message type. Keep this separate from ordinary touch-line scrips.
                subscribe_index = getattr(ws, "subscribe_index", None)
                if not callable(subscribe_index):
                    raise RuntimeError("Installed Kotak SDK lacks SFeed subscribe_index support")
                await subscribe_index(index_tokens)
            # SDK subscribe methods wait for the server acknowledgement (up to ack_wait_timeout).
            trading_symbols = getattr(ws, "trading_symbols", {}) or {}
            ack_count = len(trading_symbols) if hasattr(trading_symbols, "__len__") else 0
            subscription_count = getattr(ws, "subscription_count", None)
            with self._lock:
                self.subscription_ack_count = ack_count
                self.subscription_ack_status = "ack_received" if ack_count else "ack_not_observed"
            self.subscription_requested.set()
            log.info("Kotak SFeed subscription calls completed: stocks=%d indices=%d ack_symbols=%d subscription_count=%s",
                     len(stock_tokens), len(index_tokens), ack_count, subscription_count)
            async for message in ws:
                if self._stop.is_set():
                    break
                if not isinstance(message, (SFeedScrip, SFeedScripLite, SFeedIndex)):
                    continue
                token = str(getattr(message, "instrument_token", "") or "")
                symbol = (
                    self._symbol_by_token.get(token)
                    or self._symbol_by_token.get(str(getattr(message, "trading_symbol", "") or ""))
                    or self._symbol_by_token.get(str(getattr(message, "name", "") or ""))
                )
                if not symbol:
                    with self._lock:
                        self._unexpected_symbols.add(token or "unknown")
                    continue
                price = getattr(message, "last_traded_price", None)
                if price is None or float(price) <= 0:
                    continue
                # Exchange timestamps are preferred; receipt time is not substituted
                # when the SDK message does not carry a valid exchange timestamp.
                raw_ts = (getattr(message, "last_update_time", None)
                          or getattr(message, "last_trade_time", None))
                if raw_ts is None:
                    # Do not manufacture exchange freshness from local receipt time.
                    continue
                try:
                    epoch = self._epoch(raw_ts)
                except (TypeError, ValueError, OverflowError, OSError):
                    continue
                if epoch <= 0:
                    continue
                tick = {
                    "type": "sf", "symbol": symbol, "ltp": float(price),
                    "volume": getattr(message, "volume_traded_today", None),
                    "timestamp": epoch, "exch_feed_time": epoch,
                }
                with self._lock:
                    self.tick_count += 1
                    self.last_tick_epoch = epoch
                    self.last_tick_monotonic = time.monotonic()
                    self._symbol_tick_counts[symbol] = self._symbol_tick_counts.get(symbol, 0) + 1
                    self._symbol_last_tick_epoch[symbol] = epoch
                    if self.first_tick_count == 0:
                        self.first_tick_count = 1
                        self.last_subscription_ok_epoch = epoch
                if not self._pending.acquire(blocking=False):
                    self._record_drop()
                    continue
                try:
                    self._loop.call_soon_threadsafe(self._put, tick)
                except RuntimeError:
                    self._pending.release()
                    self._record_drop()
        self.connected.clear()

    def _runner(self):
        loop = asyncio.new_event_loop()
        self._feed_loop = loop
        asyncio.set_event_loop(loop)
        try:
            self._feed_task = loop.create_task(self._consume())
            loop.run_until_complete(self._feed_task)
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            if not self._stop.is_set():
                self.subscription_error = f"{type(exc).__name__}: {str(exc)[:180]}"
                self.last_disconnect_reason = self.subscription_error
                log.exception("Kotak SFeed stopped: %s", self.subscription_error)
        finally:
            self.connected.clear()
            pending = asyncio.all_tasks(loop)
            for task in pending:
                task.cancel()
            if pending:
                loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            loop.close()
            self._feed_loop = None
            self._feed_task = None

    async def wait_until_subscribed(self, timeout=45, poll_interval=0.05):
        """Wait for SDK subscribe calls to finish, or surface the real failure."""
        deadline = time.monotonic() + max(0.1, float(timeout))
        while True:
            if self.subscription_error:
                raise RuntimeError(f"Kotak SFeed startup failed: {self.subscription_error}")
            if self.subscription_requested.is_set():
                return self.metrics()
            thread = self._thread
            if thread is not None and not thread.is_alive() and not self.connected.is_set():
                raise RuntimeError("Kotak SFeed worker exited before subscriptions completed")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                stage = "subscription acknowledgement" if self.connected.is_set() else "WebSocket connection"
                raise TimeoutError(f"Timed out waiting for Kotak SFeed {stage} after {timeout}s")
            await asyncio.sleep(min(float(poll_interval), remaining))

    def start(self, loop):
        self._loop = loop
        self._stop.clear()
        self._thread = threading.Thread(target=self._runner, name="kotak-sfeed", daemon=True)
        self._thread.start()

    def restart(self, loop):
        self.stop()
        with self._lock:
            self.reconnect_count += 1
            self.subscription_ack_count = 0
            self.subscription_ack_status = None
            self.first_tick_count = 0
            self.subscription_error = None
            self.last_tick_epoch = None
            self.last_tick_monotonic = None
            self._symbol_tick_counts.clear()
            self._symbol_last_tick_epoch.clear()
            self._unexpected_symbols.clear()
        self.subscription_requested.clear()
        self.start(loop)

    def stop(self):
        self._stop.set()
        self.connected.clear()
        loop, task = self._feed_loop, self._feed_task
        if loop and task and not task.done():
            loop.call_soon_threadsafe(task.cancel)
        if self._thread and self._thread.is_alive() and self._thread is not threading.current_thread():
            self._thread.join(timeout=10)

    def metrics(self):
        with self._lock:
            observed = set(self._symbol_tick_counts)
            return {
                "tick_count": self.tick_count,
                "last_tick_monotonic": self.last_tick_monotonic,
                "last_tick_epoch": self.last_tick_epoch,
                "last_subscription_ok_epoch": self.last_subscription_ok_epoch,
                "dropped_ticks": self.dropped_ticks,
                "queue_size": self.queue.qsize(),
                "expected_symbols": len(self._expected_symbols),
                "symbols_seen": len(observed),
                "symbols_missing": sorted(self._expected_symbols - observed),
                "symbol_tick_counts": dict(self._symbol_tick_counts),
                "symbol_last_tick_epoch": dict(self._symbol_last_tick_epoch),
                "unexpected_symbols": sorted(self._unexpected_symbols),
                "subscription_requested": self.subscription_requested.is_set(),
                "subscription_ack_count": self.subscription_ack_count,
                "subscription_ack_status": self.subscription_ack_status,
                "first_tick_count": self.first_tick_count,
                "subscription_status": ("first_tick_received" if self.first_tick_count else
                                        "subscription_call_completed" if self.subscription_requested.is_set() else None),
                "first_tick_epoch": self.last_subscription_ok_epoch,
                "subscription_error": self.subscription_error,
                "reconnect_count": self.reconnect_count,
                "last_disconnect_reason": self.last_disconnect_reason,
            }

    def is_healthy(self, max_tick_age=120, now=None):
        now = time.time() if now is None else now
        with self._lock:
            return bool(self.connected.is_set() and self.first_tick_count > 0
                        and self.last_tick_epoch is not None and now - self.last_tick_epoch <= max_tick_age
                        and self.dropped_ticks == 0)
