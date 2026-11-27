"""Fixed-checkpoint snapshot logger: scheduling, contents, no side effects."""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from src.market.models import OrderBook, WindowMarket
from src.persistence.db import Database
from src.recording.snapshots import WindowSnapshotter


class _Buffer:
    def __init__(self, now: float) -> None:
        self.last_recv_ts = now

    def latest_price(self):
        return 100.0

    def twap_ending_at(self, end_ts, window_s=60.0):
        return 100.0

    def mean_between(self, a, b):
        return 100.0

    def sigma(self, lookback_s, min_samples):
        return 0.0002


class _Books:
    def __init__(self) -> None:
        up = OrderBook("up")
        up.apply_snapshot(
            [{"price": "0.48", "size": "10"}],
            [{"price": "0.52", "size": "8"}, {"price": "0.53", "size": "7"}],
            ts=1000.0,
        )
        down = OrderBook("down")
        down.apply_snapshot(
            [{"price": "0.48", "size": "9"}],
            [{"price": "0.52", "size": "6"}],
            ts=1000.0,
        )
        self.books = {"up": up, "down": down}

    def book(self, token):
        return self.books.get(token)


def _market(**overrides) -> WindowMarket:
    data = {
        "asset": "BTC",
        "start_ts": 1000,
        "end_ts": 1300,
        "slug": "btc-updown-5m-1000",
        "up_token": "up",
        "down_token": "down",
        "price_to_beat": 100.0,
    }
    data.update(overrides)
    return WindowMarket(**data)


def _params() -> SimpleNamespace:
    return SimpleNamespace(
        trading_enabled=True,
        trading_mode="paper",
        sigma_lookback_s=600,
        min_sigma_samples=120,
    )


def test_due_respects_checkpoints_grace_and_skips():
    db = Database(":memory:")
    try:
        snap = WindowSnapshotter(db, [60, 180, 240], grace_s=10.0)
        market = _market()
        assert snap.due("BTC", 1000, 1059.9) == []
        snap.capture_due(
            asset="BTC",
            market=market,
            now=1060.2,
            params=_params(),
            buffer=_Buffer(1060.2),
            books=_Books(),
        )
        # Already captured / not yet due.
        assert snap.due("BTC", 1000, 1061.0) == []
        # 180 is 10s late: still inside the grace window.
        assert snap.due("BTC", 1000, 1190.0) == [180]
        snap.capture_due(
            asset="BTC",
            market=market,
            now=1190.0,
            params=_params(),
            buffer=_Buffer(1190.0),
            books=_Books(),
        )
        # 240 is 11s late: skip instead of writing stale data.
        assert snap.due("BTC", 1000, 1251.0) == []
        assert snap.skipped == 1
    finally:
        db.close()


def test_capture_writes_fair_and_book_fields_without_mutating_market():
    db = Database(":memory:")
    try:
        snap = WindowSnapshotter(db, [60, 180], grace_s=10.0)
        market = _market(price_to_beat=None)
        books = _Books()
        snap.capture_due(
            asset="BTC",
            market=market,
            now=1060.2,
            params=_params(),
            buffer=_Buffer(1060.2),
            books=books,
        )
        rows = db.window_snapshot_rows("BTC", 1000)
        assert len(rows) == 1
        row = rows[0]
        assert row["checkpoint_s"] == 60
        assert row["status"] == "ok"
        assert row["p0"] == pytest.approx(100.0)
        assert row["p0_source"] == "rtds"
        assert row["fair_up"] == pytest.approx(0.5, abs=0.02)
        assert row["up_bid"] == pytest.approx(0.48)
        assert row["up_ask"] == pytest.approx(0.52)
        assert row["up_mid"] == pytest.approx(0.50)
        assert row["up_depth"] == pytest.approx(15.0)
        assert row["down_ask"] == pytest.approx(0.52)
        assert row["trading_enabled"] == 1
        # The snapshotter must not change the live market object.
        assert market.price_to_beat is None
        assert market.p0_source == "gamma"
    finally:
        db.close()


def test_capture_is_idempotent_and_disabled_is_a_noop():
    db = Database(":memory:")
    try:
        snap = WindowSnapshotter(db, [60], grace_s=10.0)
        market = _market()
        for _ in range(2):
            snap.capture_due(
                asset="BTC",
                market=market,
                now=1060.2,
                params=_params(),
                buffer=_Buffer(1060.2),
                books=_Books(),
            )
        assert db.count_window_snapshots() == 1

        disabled = WindowSnapshotter(db, [60], enabled=False)
        disabled.capture_due(
            asset="BTC",
            market=market,
            now=1060.2,
            params=_params(),
            buffer=_Buffer(1060.2),
            books=_Books(),
        )
        assert db.count_window_snapshots() == 1
        assert disabled.health()["written"] == 0
    finally:
        db.close()


def test_health_reports_counts():
    db = Database(":memory:")
    try:
        snap = WindowSnapshotter(db, [60, 180], grace_s=10.0)
        snap.capture_due(
            asset="BTC",
            market=_market(),
            now=1060.2,
            params=_params(),
            buffer=_Buffer(1060.2),
            books=_Books(),
        )
        health = snap.health()
        assert health["enabled"] is True
        assert health["checkpoints"] == [60, 180]
        assert health["written"] == 1
        assert health["errors"] == 0
    finally:
        db.close()
