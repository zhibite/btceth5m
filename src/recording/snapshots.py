"""Read-only fixed-checkpoint snapshots for offline fair calibration.

The strategy already computes a fair probability every tick, but the signals
table only stores rows that pass an edge threshold (and is rate-limited). That
selection bias makes it unsuitable for calibration. This module writes one
snapshot per asset/window at fixed seconds after the window opens, regardless
of whether a signal is logged or a trade is taken.

It is deliberately read-only with respect to trading:

  * it only reads the WindowMarket, PriceBuffer and OrderBook objects;
  * it never mutates the market, position, risk or subscription state;
  * it only inserts into the separate ``window_snapshots`` table;
  * every failure is swallowed and counted, never raised into the engine.

The offline ``python -m src.research.calibration`` script consumes the table.
"""
from __future__ import annotations

import time
from typing import Any, Optional

from src.infra.logging import get_logger
from src.strategy.fair_value import fair_probability

log = get_logger(__name__)

DEFAULT_CHECKPOINTS = (60, 120, 180, 210, 240, 270)


class WindowSnapshotter:
    def __init__(
        self,
        db: Any,
        checkpoints=DEFAULT_CHECKPOINTS,
        *,
        enabled: bool = True,
        grace_s: float = 10.0,
    ) -> None:
        self.db = db
        self.enabled = bool(enabled)
        self.checkpoints = sorted(
            {
                int(value)
                for value in checkpoints
                if 0 < int(value) < 300
            }
        )
        self.grace_s = max(0.0, float(grace_s))
        self._seen: dict[tuple[str, int], set[int]] = {}
        self._last_prune = 0.0
        self._last_error_log = 0.0
        self.written = 0
        self.errors = 0
        self.skipped = 0
        self.last_error = ""
        self.last_write_ts = 0.0

    # ── scheduling ───────────────────────────────────────────────────────
    def due(self, asset: str, start_ts: int, now: float) -> list[int]:
        """Checkpoints that should be captured on this tick.

        A checkpoint is captured when ``rel`` has just crossed it (within
        ``grace_s``). If the engine restarted long after a checkpoint, it is
        marked skipped instead of back-filled with stale current data.
        """
        if not self.enabled or not self.checkpoints:
            return []
        asset = str(asset).upper()
        start_ts = int(start_ts)
        rel = float(now) - start_ts
        key = (asset, start_ts)
        seen = self._seen.get(key)
        if seen is None:
            seen = set()
            self._seen[key] = seen
        out: list[int] = []
        for checkpoint in self.checkpoints:
            if checkpoint in seen:
                continue
            if checkpoint <= rel <= checkpoint + self.grace_s:
                out.append(checkpoint)
            elif rel > checkpoint + self.grace_s:
                seen.add(checkpoint)
                self.skipped += 1
        self._maybe_prune(now)
        return out

    # ── capture ──────────────────────────────────────────────────────────
    def capture_due(
        self,
        *,
        asset: str,
        market: Any,
        now: float,
        params: Any,
        buffer: Any,
        books: Any,
    ) -> None:
        if not self.enabled or market is None:
            return
        asset = str(asset).upper()
        checkpoints = self.due(asset, market.start_ts, now)
        if not checkpoints:
            return
        try:
            row = self._build_row(asset, market, now, params, buffer, books)
        except Exception as exc:  # noqa: BLE001
            self._record_error(exc, now)
            self._mark_seen(asset, market.start_ts, checkpoints)
            return
        for checkpoint in checkpoints:
            row["checkpoint_s"] = checkpoint
            row["rel_s"] = float(now) - float(market.start_ts)
            try:
                self.db.insert_window_snapshot(**row)
                self.written += 1
                self.last_write_ts = float(now)
            except Exception as exc:  # noqa: BLE001
                self._record_error(exc, now)
        self._mark_seen(asset, market.start_ts, checkpoints)

    def _build_row(
        self,
        asset: str,
        market: Any,
        now: float,
        params: Any,
        buffer: Any,
        books: Any,
    ) -> dict[str, Any]:
        start_ts = int(market.start_ts)
        end_ts = int(market.end_ts)
        lookback = float(market.twap_lookback or 60)
        spot = buffer.latest_price() if buffer is not None else None
        twap60 = (
            buffer.twap_ending_at(now, lookback) if buffer is not None else None
        )
        p0 = market.price_to_beat
        p0_source = str(market.p0_source or "pending") if p0 is not None else "pending"
        if p0 is None and buffer is not None:
            p0 = buffer.twap_ending_at(start_ts, lookback)
            if p0 is not None:
                p0_source = "rtds"
        sigma = (
            buffer.sigma(params.sigma_lookback_s, params.min_sigma_samples)
            if buffer is not None
            else None
        )

        status = "ok"
        if buffer is None or spot is None:
            status = "no_feed"
        elif now - buffer.last_recv_ts > 5.0:
            status = "stale_feed"
        elif p0 is None:
            status = "waiting_p0"
        elif sigma is None:
            status = "warming_up_sigma"

        detail: Optional[dict[str, Any]] = None
        if p0 is not None and spot is not None and sigma is not None and now < end_ts:
            try:
                detail = fair_probability(
                    p0=float(p0),
                    spot=float(spot),
                    sigma=float(sigma),
                    now=float(now),
                    end_ts=float(end_ts),
                    twap_window=lookback,
                    mean_between=buffer.mean_between,
                )
            except Exception:  # noqa: BLE001
                detail = None
        if status == "ok" and detail is None:
            status = "fair_unavailable"

        fair_up = float(detail["fair"]) if detail is not None else None
        fair_down = 1.0 - fair_up if fair_up is not None else None

        up_book = books.book(market.up_token) if books is not None else None
        down_book = books.book(market.down_token) if books is not None else None
        up = self._book_stats(up_book, now)
        down = self._book_stats(down_book, now)
        best_side, best_edge = self._best_side(fair_up, fair_down, up, down)

        return {
            "ts": float(now),
            "asset": asset,
            "start_ts": start_ts,
            "end_ts": end_ts,
            "slug": market.slug,
            "status": status,
            "trading_enabled": 1 if bool(params.trading_enabled) else 0,
            "trading_mode": str(params.trading_mode),
            "p0": p0,
            "p0_source": p0_source,
            "spot": spot,
            "twap60": twap60,
            "sigma": sigma,
            "fair_up": fair_up,
            "fair_down": fair_down,
            "e_close": detail.get("e_close") if detail else None,
            "sd": detail.get("sd") if detail else None,
            "z": detail.get("z") if detail else None,
            "observed_s": detail.get("observed_s") if detail else None,
            "remaining_s": detail.get("remaining_s") if detail else None,
            "up_token": market.up_token,
            "down_token": market.down_token,
            "up_bid": up["bid"],
            "up_ask": up["ask"],
            "up_mid": up["mid"],
            "up_spread": up["spread"],
            "up_depth": up["depth"],
            "up_age_s": up["age_s"],
            "down_bid": down["bid"],
            "down_ask": down["ask"],
            "down_mid": down["mid"],
            "down_spread": down["spread"],
            "down_depth": down["depth"],
            "down_age_s": down["age_s"],
            "best_side": best_side,
            "best_edge": best_edge,
        }

    @staticmethod
    def _book_stats(book: Any, now: float) -> dict[str, Optional[float]]:
        if book is None:
            return {
                "bid": None,
                "ask": None,
                "mid": None,
                "spread": None,
                "depth": None,
                "age_s": None,
            }
        bid = book.best_bid()
        ask = book.best_ask()
        mid = (
            (float(bid) + float(ask)) / 2.0
            if bid is not None and ask is not None
            else None
        )
        spread = (
            float(ask) - float(bid)
            if bid is not None and ask is not None
            else None
        )
        try:
            depth = float(sum(size for _, size in book.asks_ascending()[:3]))
        except Exception:  # noqa: BLE001
            depth = None
        age = (
            float(now) - float(book.updated_ts)
            if getattr(book, "updated_ts", 0.0)
            else None
        )
        return {
            "bid": bid,
            "ask": ask,
            "mid": mid,
            "spread": spread,
            "depth": depth,
            "age_s": age,
        }

    @staticmethod
    def _best_side(
        fair_up: Optional[float],
        fair_down: Optional[float],
        up: dict[str, Optional[float]],
        down: dict[str, Optional[float]],
    ) -> tuple[Optional[str], Optional[float]]:
        # Raw model edge before fees; the offline script re-applies the exact
        # fee/gates. This is only a convenience label on the snapshot row.
        candidates: list[tuple[str, float]] = []
        if fair_up is not None and up["ask"] is not None:
            candidates.append(("UP", float(fair_up) - float(up["ask"])))
        if fair_down is not None and down["ask"] is not None:
            candidates.append(("DOWN", float(fair_down) - float(down["ask"])))
        if not candidates:
            return None, None
        return max(candidates, key=lambda item: item[1])

    # ── bookkeeping ──────────────────────────────────────────────────────
    def _mark_seen(self, asset: str, start_ts: int, checkpoints) -> None:
        key = (str(asset).upper(), int(start_ts))
        seen = self._seen.setdefault(key, set())
        seen.update(int(c) for c in checkpoints)

    def _maybe_prune(self, now: float) -> None:
        if now - self._last_prune < 300.0:
            return
        self._last_prune = float(now)
        cutoff = int(now) // 300 * 300 - 900
        for key in [key for key in self._seen if key[1] < cutoff]:
            self._seen.pop(key, None)

    def _record_error(self, exc: Exception, now: float) -> None:
        self.errors += 1
        self.last_error = repr(exc)
        if now - self._last_error_log >= 60.0:
            self._last_error_log = float(now)
            log.warning("snapshots.failed", error=repr(exc))

    def health(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "checkpoints": list(self.checkpoints),
            "grace_s": self.grace_s,
            "written": self.written,
            "errors": self.errors,
            "skipped": self.skipped,
            "last_error": self.last_error,
            "last_write_ts": self.last_write_ts,
        }
