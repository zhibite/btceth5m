"""Live Chainlink price feed from Polymarket PolyBolt.

The legacy RTDS price topics were retired on 2026-11-30. PolyBolt replaces
them at ``wss://ws-live-v2.polymarket.com/ws``:

  * every price channel needs CLOB API credentials in an ``auth`` frame;
  * Chainlink-served channels also need a Chainlink Data Streams key;
  * raw spot is ``price.crypto`` with ``provider=chainlink``;
  * the 60s TWAP is ``price.crypto.twap`` with ``window_seconds=60``.

One WebSocket is opened per asset, as in the final RTDS implementation. That
keeps the watchdog and reconnect logic isolated per symbol. Messages are
normalized back into the legacy RTDS shape before they reach the recorder, so
the existing ``rtds_*.jsonl`` files and replay scripts keep working.

Buffer methods used by the strategy:
  * latest_price()
  * mean_between(a, b)          -> observed part of the settlement TWAP
  * twap_ending_at(end, window) -> close reference for settlement
  * sigma(lookback, min_samples)-> per-second log-return volatility
"""
from __future__ import annotations

import asyncio
import json
import math
import time
from collections import deque
from typing import Optional

import numpy as np
import websockets

from src.infra.logging import get_logger

log = get_logger(__name__)

# Legacy RTDS symbols. Still used for the normalized recorder payload and for
# the replay/test helpers; the live PolyBolt subscription uses the no-slash
# symbols below.
SYMBOLS = {
    "BTC": "btc/usd",
    "ETH": "eth/usd",
    "BNB": "bnb/usd",
    "SOL": "sol/usd",
    "XRP": "xrp/usd",
    "DOGE": "doge/usd",
    "HYPE": "hype/usd",
}

# PolyBolt symbols: lowercase, no slash, USD quoted.
POLYBOLT_SYMBOLS = {
    "BTC": "btcusd",
    "ETH": "ethusd",
    "BNB": "bnbusd",
    "SOL": "solusd",
    "XRP": "xrpusd",
    "DOGE": "dogeusd",
    "HYPE": "hypeusd",
}


def symbol_for(asset: str) -> str:
    key = str(asset).upper()
    return SYMBOLS.get(key, f"{key.lower()}/usd")


def polybolt_symbol_for(asset: str) -> str:
    key = str(asset).upper()
    return POLYBOLT_SYMBOLS.get(key, f"{key.lower()}usd")


class PriceBuffer:
    def __init__(self, retention_s: float = 900.0) -> None:
        self.retention_s = float(retention_s)
        self._pts: deque[tuple[float, float]] = deque()
        self.last_recv_ts: float = 0.0
        self.message_count: int = 0

    def add(self, ts: float, price: float) -> None:
        if not math.isfinite(price) or price <= 0:
            return
        if self._pts and ts <= self._pts[-1][0]:
            # Backfill overlapping the live stream: keep the newer live point.
            return
        self._pts.append((float(ts), float(price)))
        cutoff = float(ts) - self.retention_s
        while self._pts and self._pts[0][0] < cutoff:
            self._pts.popleft()
        self.last_recv_ts = time.time()
        self.message_count += 1

    def latest(self) -> Optional[tuple[float, float]]:
        return self._pts[-1] if self._pts else None

    def latest_price(self) -> Optional[float]:
        return self._pts[-1][1] if self._pts else None

    def count_between(self, a: float, b: float) -> int:
        return sum(1 for ts, _ in self._pts if a <= ts < b)

    def mean_between(self, a: float, b: float) -> Optional[float]:
        vals = [p for ts, p in self._pts if a <= ts < b]
        if not vals:
            return None
        return float(sum(vals) / len(vals))

    def twap_ending_at(self, end_ts: float, window_s: float = 60.0) -> Optional[float]:
        start = end_ts - window_s
        vals = [p for ts, p in self._pts if start <= ts < end_ts]
        # Require most of the window so a partial buffer cannot masquerade as
        # the official TWAP. Settlement falls back to Gamma when this is None.
        if len(vals) < max(15, int(window_s * 0.6)):
            return None
        return float(sum(vals) / len(vals))

    def sigma(self, lookback_s: float, min_samples: int) -> Optional[float]:
        if len(self._pts) < min_samples:
            return None
        now = self._pts[-1][0]
        pts = [(ts, p) for ts, p in self._pts if ts >= now - lookback_s]
        if len(pts) < min_samples:
            return None
        returns: list[float] = []
        for (t0, p0), (t1, p1) in zip(pts, pts[1:]):
            dt = t1 - t0
            if dt <= 0 or dt > 3.0:
                continue
            if p0 > 0 and p1 > 0:
                returns.append(math.log(p1 / p0))
        if len(returns) < 30:
            return None
        value = float(np.std(np.asarray(returns, dtype=float), ddof=1))
        if not math.isfinite(value) or value <= 0:
            return None
        return value

    def points(self) -> int:
        return len(self._pts)

    def health(self) -> dict:
        latest = self.latest()
        return {
            "points": len(self._pts),
            "last_recv_ts": self.last_recv_ts,
            "last_price": latest[1] if latest else None,
            "last_data_ts": latest[0] if latest else None,
            "messages": self.message_count,
        }


class RtdsFeed:
    # Legacy topic names retained for recorder/replay compatibility.
    TOPIC = "crypto_prices_chainlink"
    TWAP_TOPIC = "crypto_prices_twap_sixty"
    BACKFILL_TOPICS = frozenset({"crypto_prices"})
    # PolyBolt channels.
    CHANNEL_RAW = "price.crypto"
    CHANNEL_TWAP = "price.crypto.twap"

    def __init__(
        self,
        assets: list[str],
        url: str,
        buffer_s: float = 900.0,
        reconnect_base_s: float = 1.0,
        reconnect_max_s: float = 30.0,
        latency=None,
        on_message=None,
        twap_topic: bool = False,
        data_timeout_s: float = 30.0,
        watch_assets: list[str] | None = None,
        *,
        api_key: str = "",
        api_secret: str = "",
        api_passphrase: str = "",
        chainlink_api_key: str = "",
        provider: str = "chainlink",
    ) -> None:
        self.assets = [a.upper() for a in assets]
        self.url = url
        self.latency = latency
        # Optional recorder tap: called with (asset, recv_ts, raw_message)
        # for every normalized message, before it reaches the price buffer.
        self.on_message = on_message
        self.twap_topic = bool(twap_topic)
        # A half-open socket can stay "connected" while sending nothing.
        self.data_timeout_s = max(5.0, float(data_timeout_s))
        self.last_raw_ts = {a: 0.0 for a in self.assets}
        self.reconnect_base_s = float(reconnect_base_s)
        self.reconnect_max_s = float(reconnect_max_s)
        self.api_key = str(api_key or "")
        self.api_secret = str(api_secret or "")
        self.api_passphrase = str(api_passphrase or "")
        self.chainlink_api_key = str(chainlink_api_key or "")
        self.provider = str(provider or "chainlink").lower()
        self.symbols = {a: polybolt_symbol_for(a) for a in self.assets}
        # Legacy symbols are only for the normalized recorder/test stream.
        self._asset_by_symbol = {
            symbol_for(a).lower(): a for a in self.assets
        }
        self._asset_by_polybolt_symbol = {
            symbol.lower(): asset for asset, symbol in self.symbols.items()
        }
        self.buffers = {a: PriceBuffer(buffer_s) for a in self.assets}
        watch = self.assets if watch_assets is None else list(watch_assets)
        self.watch_assets = [
            str(a).upper() for a in watch if str(a).upper() in self.buffers
        ]
        self.connected = {a: False for a in self.assets}
        self.last_error = {a: "" for a in self.assets}
        self.messages = {a: 0 for a in self.assets}
        self.last_msg_ts = {a: 0.0 for a in self.assets}
        self.last_source = {a: "" for a in self.assets}
        self.reconnects = 0
        self._running = False
        self._tasks: list[asyncio.Task] = []

    def buffer(self, asset: str) -> Optional[PriceBuffer]:
        return self.buffers.get(asset.upper())

    def set_watch_assets(self, assets) -> None:
        """Update the watchdog set when a coin is enabled/disabled at runtime."""
        clean = [str(a).upper() for a in assets]
        self.watch_assets = [a for a in clean if a in self.buffers]

    @property
    def auth_configured(self) -> bool:
        return bool(
            self.api_key and self.api_secret and self.api_passphrase
        )

    @property
    def chainlink_configured(self) -> bool:
        return bool(self.chainlink_api_key)

    def _config_error(self) -> str:
        if not self.auth_configured:
            return (
                "PolyBolt CLOB credentials missing "
                "(API_KEY / API_SECRET / API_PASSPHRASE)"
            )
        if self.provider == "chainlink" and not self.chainlink_configured:
            return "PolyBolt Chainlink API key missing (CHAINLINK_API_KEY)"
        if self.twap_topic and not self.chainlink_configured:
            return "PolyBolt TWAP requires CHAINLINK_API_KEY"
        return ""

    def start(self) -> None:
        reason = self._config_error()
        if reason:
            for asset in self.assets:
                self.last_error[asset] = reason
            log.error("polybolt.config_error", error=reason)
            return
        self._running = True
        self._tasks = [
            asyncio.create_task(self._run_asset(asset), name=f"rtds-{asset}")
            for asset in self.assets
        ]
        log.info(
            "polybolt.started",
            assets=self.assets,
            symbols=list(self.symbols.values()),
            connections=len(self._tasks),
            url=self.url,
            provider=self.provider,
            chainlink_key=bool(self.chainlink_api_key),
        )

    async def stop(self) -> None:
        self._running = False
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            try:
                await task
            except asyncio.CancelledError:
                pass
        self._tasks.clear()
        for asset in self.assets:
            self.connected[asset] = False

    def health(self) -> dict:
        now = time.time()
        out = {}
        for asset in self.assets:
            last_raw = self.last_raw_ts.get(asset, 0.0)
            watched = asset in self.watch_assets
            out[asset] = {
                "connected": self.connected.get(asset, False),
                "last_error": self.last_error.get(asset, ""),
                "messages": self.messages.get(asset, 0),
                "last_msg_ts": self.last_msg_ts.get(asset, 0.0),
                "last_raw_ts": last_raw,
                "raw_age_s": (now - last_raw) if last_raw and watched else None,
                "data_timeout_s": self.data_timeout_s,
                "watched": watched,
                "provider": self.provider,
                "symbol": self.symbols.get(asset, ""),
                "last_source": self.last_source.get(asset, ""),
                "auth_configured": self.auth_configured,
                "chainlink_configured": self.chainlink_configured,
                **self.buffers[asset].health(),
            }
        return out

    def _raw_stale(self, asset: str, now: float | None = None) -> bool:
        last = self.last_raw_ts.get(str(asset).upper(), 0.0)
        if not last:
            # Before the first print a fresh connection is warming up, not
            # stale; the connect-time reset below starts the timer.
            return False
        now = time.time() if now is None else float(now)
        return now - last > self.data_timeout_s

    def stale_assets(self, now: float | None = None) -> list[str]:
        """Watched assets whose raw Chainlink stream has gone silent."""
        return [a for a in self.watch_assets if self._raw_stale(a, now)]

    # ── subscription / authentication ────────────────────────────────────
    def subscriptions(self, asset: str | None = None) -> list[dict]:
        """PolyBolt channel/filter subscriptions for one asset or all assets."""
        targets = [str(asset).upper()] if asset else self.assets
        out: list[dict] = []
        for target in targets:
            symbol = self.symbols[target]
            out.append(
                {
                    "channel": self.CHANNEL_RAW,
                    "filter": {
                        "symbol": symbol,
                        "provider": self.provider,
                    },
                }
            )
            if self.twap_topic:
                # TWAP is Chainlink-only on PolyBolt.
                out.append(
                    {
                        "channel": self.CHANNEL_TWAP,
                        "filter": {
                            "symbol": symbol,
                            "window_seconds": 60,
                            "provider": "chainlink",
                        },
                    }
                )
        return out

    def auth_frame(self, asset: str) -> dict:
        frame = {
            "op": "auth",
            "rid": f"auth-{asset}",
            "auth": {
                "apiKey": self.api_key,
                "secret": self.api_secret,
                "passphrase": self.api_passphrase,
            },
        }
        if self.chainlink_api_key:
            frame["chainlink_api_key"] = self.chainlink_api_key
        return frame

    def subscribe_frame(self, asset: str) -> dict:
        return {
            "op": "subscribe",
            "rid": f"sub-{asset}",
            "subscriptions": self.subscriptions(asset),
        }

    async def _wait_authed(
        self, ws, asset: str, timeout_s: float = 10.0
    ) -> None:
        end = time.time() + max(1.0, float(timeout_s))
        while self._running and time.time() < end:
            try:
                msg = await asyncio.wait_for(
                    ws.recv(), timeout=max(0.1, end - time.time())
                )
            except asyncio.TimeoutError:
                break
            try:
                data = json.loads(msg)
            except (TypeError, ValueError):
                continue
            if not isinstance(data, dict):
                continue
            op = data.get("op")
            if op == "authed":
                return
            if op == "error":
                code = str(data.get("code") or "")
                self.last_error[asset] = f"polybolt auth error: {code}"
                raise ConnectionError(f"polybolt auth error: {code}")
            # Ignore pong / early acknowledgements.
        raise ConnectionError("polybolt auth timeout")

    async def _run_asset(self, asset: str) -> None:
        """Keep one authenticated PolyBolt connection per asset alive."""
        subscription = self.subscribe_frame(asset)
        delay = self.reconnect_base_s
        while self._running:
            try:
                async with websockets.connect(
                    self.url,
                    ping_interval=None,
                    open_timeout=15,
                    close_timeout=5,
                ) as ws:
                    await ws.send(json.dumps(self.auth_frame(asset)))
                    await self._wait_authed(ws, asset)
                    await ws.send(json.dumps(subscription))
                    self.connected[asset] = True
                    self.last_error[asset] = ""
                    # Start the watchdog from connect, not from the last print
                    # of the previous socket.
                    self.last_raw_ts[asset] = time.time()
                    delay = self.reconnect_base_s
                    log.info(
                        "polybolt.connected",
                        asset=asset,
                        symbol=self.symbols[asset],
                        subscriptions=len(subscription["subscriptions"]),
                        provider=self.provider,
                        watched=asset in self.watch_assets,
                        data_timeout_s=self.data_timeout_s,
                    )
                    while self._running:
                        try:
                            msg = await asyncio.wait_for(
                                ws.recv(), timeout=2.0
                            )
                        except asyncio.TimeoutError:
                            msg = None
                        if msg is not None:
                            self._handle_polybolt(asset, msg, time.time())
                        if asset in self.watch_assets and self._raw_stale(asset):
                            raise ConnectionError(
                                f"polybolt raw data timeout: {asset} "
                                f"(>{self.data_timeout_s:.0f}s)"
                            )
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                self.reconnects += 1
                self.connected[asset] = False
                self.last_error[asset] = repr(exc)
                log.warning(
                    "polybolt.reconnect",
                    asset=asset,
                    error=repr(exc),
                    delay_s=delay,
                )
                await asyncio.sleep(delay)
                delay = min(delay * 2.0, self.reconnect_max_s)
            finally:
                self.connected[asset] = False

    # ── message handling ─────────────────────────────────────────────────
    def _handle_polybolt(
        self, asset: str, msg, recv_ts: float | None = None
    ) -> None:
        """Route one PolyBolt frame, normalizing it for the legacy buffers."""
        try:
            data = json.loads(msg)
        except (TypeError, ValueError):
            return
        if not isinstance(data, dict):
            return
        recv_ts = float(recv_ts if recv_ts is not None else time.time())
        op = data.get("op")
        if op:
            if op == "error":
                code = str(data.get("code") or "")
                self.last_error[asset] = f"polybolt error: {code}"
                raise ConnectionError(f"polybolt error: {code}")
            if op == "subscribed":
                log.info(
                    "polybolt.subscribed",
                    asset=asset,
                    channel=data.get("channel"),
                    provider=data.get("provider"),
                )
            # authed/pong and other acknowledgements carry no price data.
            return
        channel = str(data.get("channel") or "")
        if channel not in (self.CHANNEL_RAW, self.CHANNEL_TWAP):
            return
        payload = data.get("payload")
        if not isinstance(payload, dict):
            return
        symbol = str(payload.get("symbol") or "").lower()
        target = asset
        if symbol:
            mapped = self._asset_by_polybolt_symbol.get(symbol)
            if mapped is None:
                # A per-asset connection should only receive its own symbol.
                return
            target = mapped
        source = str(payload.get("source") or "")
        if source:
            previous = self.last_source.get(target, "")
            self.last_source[target] = source
            if (
                source.lower() != "chainlink"
                and self.provider == "chainlink"
                and source.lower() != previous.lower()
            ):
                log.warning(
                    "polybolt.source", asset=target, source=source
                )
        dropped = data.get("dropped")
        if dropped:
            log.warning(
                "polybolt.dropped",
                asset=target,
                channel=channel,
                dropped=dropped,
            )
        if channel == self.CHANNEL_RAW:
            self._ingest_polybolt_raw(target, data, payload, recv_ts)
        else:
            self._ingest_polybolt_twap(target, data, payload, recv_ts)

    @staticmethod
    def _polybolt_value(item: dict) -> Optional[float]:
        value = item.get("full_accuracy_value")
        if value is None:
            value = item.get("value")
        if value is None:
            return None
        try:
            out = float(value)
        except (TypeError, ValueError):
            return None
        return out if math.isfinite(out) else None

    def _normalized_payload(
        self, payload: dict, *, twap: bool
    ) -> Optional[dict]:
        """Convert a PolyBolt payload to the legacy RTDS payload shape."""
        clean: dict = {}
        if twap:
            clean["window_s"] = int(payload.get("window_seconds") or 60)
        source = payload.get("source")
        if source is not None:
            clean["source"] = source
        if isinstance(payload.get("data"), list):
            points = []
            for item in payload.get("data") or []:
                if not isinstance(item, dict):
                    continue
                value = self._polybolt_value(item)
                try:
                    ts_ms = float(item["timestamp"])
                except (KeyError, TypeError, ValueError):
                    continue
                if value is None:
                    continue
                point = {"timestamp": ts_ms, "value": value}
                if item.get("full_accuracy_value") is not None:
                    point["full_accuracy_value"] = item["full_accuracy_value"]
                points.append(point)
            if not points:
                return None
            clean["data"] = points
            return clean
        try:
            ts_ms = float(payload["timestamp"])
        except (KeyError, TypeError, ValueError):
            return None
        value = self._polybolt_value(payload)
        if value is None:
            return None
        clean["timestamp"] = ts_ms
        clean["value"] = value
        if payload.get("full_accuracy_value") is not None:
            clean["full_accuracy_value"] = payload["full_accuracy_value"]
        return clean

    def _ingest_polybolt_raw(
        self, asset: str, data: dict, payload: dict, recv_ts: float
    ) -> None:
        clean = self._normalized_payload(payload, twap=False)
        if clean is None:
            return
        publish_ms = data.get("ts")
        legacy = {
            "topic": self.TOPIC,
            "type": "update",
            "timestamp": int(
                float(publish_ms)
                if publish_ms is not None
                else recv_ts * 1000.0
            ),
            "payload": {"symbol": symbol_for(asset), **clean},
        }
        self._process(asset, legacy, recv_ts)

    def _ingest_polybolt_twap(
        self, asset: str, data: dict, payload: dict, recv_ts: float
    ) -> None:
        clean = self._normalized_payload(payload, twap=True)
        if clean is None:
            return
        publish_ms = data.get("ts")
        legacy = {
            "topic": self.TWAP_TOPIC,
            "type": "update",
            "timestamp": int(
                float(publish_ms)
                if publish_ms is not None
                else recv_ts * 1000.0
            ),
            "payload": {"symbol": symbol_for(asset), **clean},
        }
        # _process records the tap but excludes TWAP from the raw buffer.
        self._process(asset, legacy, recv_ts)

    def _handle_any(self, msg, recv_ts: float | None = None) -> None:
        """Route one multiplexed RTDS message by its payload symbol."""
        try:
            data = json.loads(msg)
        except (TypeError, ValueError):
            return
        if not isinstance(data, dict):
            return
        payload = data.get("payload")
        symbol = payload.get("symbol") if isinstance(payload, dict) else None
        asset = self._asset_by_symbol.get(str(symbol).lower()) if symbol else None
        if asset is None:
            # A single-asset feed cannot be ambiguous; keep old behavior for
            # custom deployments and tests that replay messages without one.
            if len(self.assets) != 1:
                return
            asset = self.assets[0]
        self._process(asset, data, recv_ts)

    def _handle(self, asset: str, msg, recv_ts: float | None = None) -> None:
        """Handle a message already attributed to ``asset`` (test/replay API)."""
        try:
            data = json.loads(msg)
        except (TypeError, ValueError):
            return
        if not isinstance(data, dict):
            return
        self._process(str(asset).upper(), data, recv_ts)

    def _process(
        self, asset: str, data: dict, recv_ts: float | None = None
    ) -> None:
        if asset not in self.buffers:
            return
        recv_ts = float(recv_ts if recv_ts is not None else time.time())
        self.messages[asset] = self.messages.get(asset, 0) + 1
        self.last_msg_ts[asset] = recv_ts
        if self.on_message is not None:
            try:
                self.on_message(asset, recv_ts, data)
            except Exception as exc:  # noqa: BLE001
                log.warning("rtds.tap_failed", asset=asset, error=repr(exc))
        # The optional TWAP topic shares the connection but must never enter
        # the raw-price buffer: two values per second would collide on
        # timestamp and corrupt the settlement model. The subscribe backfill
        # (``crypto_prices``) is the same raw Chainlink series, so accept it.
        topic = data.get("topic")
        if topic is not None:
            topic = str(topic)
            # TWAP shares the socket but must never enter the raw-price
            # buffer; only TOPIC and the subscribe backfill are raw prints.
            if topic != self.TOPIC and topic not in self.BACKFILL_TOPICS:
                return
        payload = data.get("payload")
        if not isinstance(payload, dict):
            return
        buf = self.buffers[asset]
        added = False
        if "data" in payload:
            for item in payload.get("data") or []:
                try:
                    buf.add(float(item["timestamp"]) / 1000.0, float(item["value"]))
                    added = True
                except (KeyError, TypeError, ValueError):
                    continue
        elif "timestamp" in payload and "value" in payload:
            try:
                data_ts_ms = float(payload["timestamp"])
                buf.add(data_ts_ms / 1000.0, float(payload["value"]))
                added = True
                publish_ts_ms = float(data.get("timestamp") or 0.0)
                if self.latency is not None and publish_ts_ms > 0:
                    self.latency.record_rtds(
                        asset, self.TOPIC, data_ts_ms, publish_ts_ms, recv_ts
                    )
            except (KeyError, TypeError, ValueError):
                pass
        if added:
            self.last_raw_ts[asset] = recv_ts
