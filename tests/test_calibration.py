"""Offline walk-forward calibration helpers and snapshot loading."""
from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

import pytest

from src.market.models import WindowMarket
from src.persistence.db import Database
from src.research.calibration import (
    SideRow,
    calibration_bins,
    load_side_rows,
    metrics,
    simulate,
    walk_forward,
)


def _snapshot(start_ts: int, **overrides):
    data = {
        "ts": start_ts + 180.0,
        "asset": "BTC",
        "start_ts": start_ts,
        "end_ts": start_ts + 300,
        "checkpoint_s": 180,
        "rel_s": 180.0,
        "slug": f"btc-updown-5m-{start_ts}",
        "status": "ok",
        "trading_enabled": 1,
        "trading_mode": "paper",
        "p0": 100.0,
        "p0_source": "gamma",
        "spot": 100.0,
        "twap60": 100.0,
        "sigma": 0.0002,
        "fair_up": 0.7,
        "fair_down": 0.3,
        "e_close": 100.0,
        "sd": 0.002,
        "z": 0.0,
        "observed_s": 0.0,
        "remaining_s": 120.0,
        "up_token": "up",
        "down_token": "down",
        "up_bid": 0.58,
        "up_ask": 0.60,
        "up_mid": 0.59,
        "up_spread": 0.02,
        "up_depth": 100.0,
        "up_age_s": 0.5,
        "down_bid": 0.40,
        "down_ask": 0.42,
        "down_mid": 0.41,
        "down_spread": 0.02,
        "down_depth": 100.0,
        "down_age_s": 0.5,
        "best_side": "UP",
        "best_edge": 0.10,
    }
    data.update(overrides)
    return data


def test_load_side_rows_reconstructs_outcome_from_next_p0():
    db = Database(":memory:")
    try:
        db.upsert_window(
            WindowMarket(
                asset="BTC", start_ts=1000, end_ts=1300,
                up_token="up", down_token="down", price_to_beat=100.0,
            )
        )
        # The next window's priceToBeat is the current window's finalPrice.
        db.upsert_window(
            WindowMarket(
                asset="BTC", start_ts=1300, end_ts=1600,
                up_token="up2", down_token="down2", price_to_beat=101.0,
            )
        )
        db.insert_window_snapshot(**_snapshot(1000))
        both, stats = load_side_rows(
            db.conn, 180, ["BTC"], side_mode="both"
        )
        assert stats["snapshots"] == 1
        assert stats["windows"] == 1
        assert stats["side_rows"] == 2
        assert stats["missing_outcome"] == 0
        up, down = both
        assert up.side == "UP" and up.win == 1
        assert down.side == "DOWN" and down.win == 0
        assert up.market_prob == pytest.approx(0.59)
        assert up.day == "1970-01-01"

        best, stats = load_side_rows(db.conn, 180, ["BTC"])
        assert stats["side_mode"] == "best"
        assert len(best) == 1
        assert best[0].side == "UP"
    finally:
        db.close()


def _synthetic_rows(days: int = 6, windows_per_day: int = 30):
    rng = random.Random(7)
    start = int(datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp())
    rows: list[SideRow] = []
    for day_index in range(days):
        day = (
            datetime(2026, 1, 1, tzinfo=timezone.utc)
            + timedelta(days=day_index)
        ).strftime("%Y-%m-%d")
        for window_index in range(windows_per_day):
            start_ts = start + day_index * 86400 + window_index * 300
            fair_up = rng.uniform(0.35, 0.95)
            outcome_up = 1 if rng.random() < fair_up else 0
            final = 101.0 if outcome_up else 99.0
            for side, fair, win in (
                ("UP", fair_up, outcome_up),
                ("DOWN", 1.0 - fair_up, 1 - outcome_up),
            ):
                ask = max(0.01, min(0.99, fair - 0.03))
                rows.append(
                    SideRow(
                        day=day,
                        asset="BTC",
                        start_ts=start_ts,
                        checkpoint_s=180,
                        side=side,
                        fair=fair,
                        bid=max(0.0, ask - 0.02),
                        ask=ask,
                        mid=max(0.0, ask - 0.01),
                        spread=0.02,
                        depth=100.0,
                        age_s=0.5,
                        sigma=0.0002,
                        rel_s=180.0,
                        win=win,
                        final=final,
                        p0=100.0,
                        window_key=f"BTC:{start_ts}",
                    )
                )
    return rows


def test_walk_forward_and_metrics_are_finite():
    rows = _synthetic_rows()
    models = ["raw_fair", "market_mid", "platt", "stack"]
    predictions, coefs, used_days = walk_forward(
        rows, models, min_train_days=2, l2=1e-3
    )

    assert used_days
    for model in models:
        preds = predictions[model]
        assert preds
        result = metrics(preds)
        assert result["n"] == len(preds)
        assert 0.0 <= result["logloss"] <= 20.0
        assert 0.0 <= result["brier"] <= 1.0
    assert coefs["stack"]
    assert coefs["platt"]


def test_simulate_chooses_one_side_per_window():
    rows = _synthetic_rows(days=4, windows_per_day=30)
    predictions, _, _ = walk_forward(rows, ["stack"], min_train_days=1)
    preds = predictions["stack"]
    result = simulate(preds, threshold=0.0, fee_rate=0.07)
    windows = {item.row.window_key for item in preds}
    assert result["n"] <= len(windows)
    assert result["n"] > 0
    assert -1.0 <= (result["pnl_per_share"] or 0.0) <= 1.0


def test_calibration_bins_cover_predictions():
    rows = _synthetic_rows(days=3, windows_per_day=30)
    predictions, _, _ = walk_forward(rows, ["stack"], min_train_days=1)
    bins = calibration_bins(predictions["stack"], bins=5)
    assert bins
    assert sum(item["n"] for item in bins) == len(predictions["stack"])
