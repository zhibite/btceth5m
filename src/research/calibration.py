"""Walk-forward calibration for the 5m TWAP fair model.

Reads ``window_snapshots`` (written by ``src.recording.snapshots``) and
evaluates whether the model's fair probability adds information beyond the
market price. Nothing here touches the live trading loop.

Usage::

    python -m src.research.calibration --db data/poly5m.db --checkpoint 180
    python -m src.research.calibration --list-checkpoints
    python -m src.research.calibration --plus --json

The key diagnostic is the stacked model::

    logit(P(win)) = a * logit(model_fair) + b * logit(market_mid) + c

``a <= 0`` out of sample means the model's fair has no incremental value over
the market price; no monotone calibration can create an edge in that case.
"""
from __future__ import annotations

import argparse
import json
import math
import sqlite3
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Optional

import numpy as np

DEFAULT_DB = "data/poly5m.db"
DEFAULT_CHECKPOINTS = (60, 120, 180, 210, 240, 270)
MODEL_NAMES = ("raw_fair", "market_mid", "platt", "stack", "stack_plus")


@dataclass(frozen=True)
class SideRow:
    day: str
    asset: str
    start_ts: int
    checkpoint_s: int
    side: str
    fair: float
    bid: Optional[float]
    ask: float
    mid: Optional[float]
    spread: Optional[float]
    depth: Optional[float]
    age_s: Optional[float]
    sigma: Optional[float]
    rel_s: Optional[float]
    win: int
    final: float
    p0: float
    window_key: str

    @property
    def market_prob(self) -> float:
        if self.mid is not None and 0.0 < self.mid < 1.0:
            return float(self.mid)
        return float(self.ask)


@dataclass(frozen=True)
class Prediction:
    row: SideRow
    p: float
    model: str


# ── probability helpers ──────────────────────────────────────────────────
def _clip_prob(p, eps: float = 1e-6):
    return np.clip(np.asarray(p, dtype=float), eps, 1.0 - eps)


def _logit(p, eps: float = 1e-6):
    p = _clip_prob(p, eps)
    return np.log(p / (1.0 - p))


def _sigmoid(z):
    z = np.clip(np.asarray(z, dtype=float), -30.0, 30.0)
    return 1.0 / (1.0 + np.exp(-z))


def fit_logit(X, y, l2: float = 1e-3) -> np.ndarray:
    """Small IRLS logistic regression; avoids a sklearn dependency."""
    X = np.asarray(X, dtype=float)
    y = np.asarray(y, dtype=float)
    beta = np.zeros(X.shape[1], dtype=float)
    for _ in range(100):
        p = _sigmoid(X @ beta)
        w = np.clip(p * (1.0 - p), 1e-9, None)
        hessian = X.T @ (X * w[:, None]) + float(l2) * np.eye(X.shape[1])
        gradient = X.T @ (y - p)
        try:
            step = np.linalg.solve(hessian, gradient)
        except np.linalg.LinAlgError:
            step = np.linalg.lstsq(hessian, gradient, rcond=None)[0]
        beta = beta + step
        if float(np.max(np.abs(step))) < 1e-9:
            break
    return beta


def design_matrix(rows: list[SideRow], spec: str, scaler=None):
    """Return (X, names, scaler) for base or plus features."""
    fair = np.array([r.fair for r in rows], dtype=float)
    market = np.array([r.market_prob for r in rows], dtype=float)
    columns = [
        np.ones(len(rows), dtype=float),
        _logit(fair),
        _logit(market),
    ]
    names = ["intercept", "logit_fair", "logit_mid"]
    if spec == "plus":
        sigma = np.array([r.sigma if r.sigma is not None else 0.0 for r in rows])
        spread = np.array([r.spread if r.spread is not None else 0.0 for r in rows])
        is_eth = np.array([1.0 if r.asset == "ETH" else 0.0 for r in rows])
        checkpoint = np.array([r.checkpoint_s / 300.0 for r in rows])
        raw = np.column_stack([sigma * 1e4, spread, is_eth, checkpoint])
        if scaler is None:
            mean = raw.mean(axis=0)
            std = raw.std(axis=0)
            std[std == 0] = 1.0
            scaler = {"mean": mean, "std": std}
        raw = (raw - scaler["mean"]) / scaler["std"]
        columns.extend([raw[:, i] for i in range(raw.shape[1])])
        names.extend(["sigma_bps_z", "spread_z", "is_eth", "checkpoint_z"])
    return np.column_stack(columns), names, scaler


def _fit_predict(
    model: str, train: list[SideRow], test: list[SideRow], l2: float
):
    y = np.array([r.win for r in train], dtype=float)
    if model == "raw_fair":
        return np.array([r.fair for r in test], dtype=float), None
    if model == "market_mid":
        return np.array([r.market_prob for r in test], dtype=float), None
    if model == "platt":
        X = np.column_stack(
            [np.ones(len(train)), _logit([r.fair for r in train])]
        )
        beta = fit_logit(X, y, l2)
        Xt = np.column_stack(
            [np.ones(len(test)), _logit([r.fair for r in test])]
        )
        return _sigmoid(Xt @ beta), beta
    if model in ("stack", "stack_plus"):
        spec = "plus" if model == "stack_plus" else "base"
        X, _, scaler = design_matrix(train, spec)
        beta = fit_logit(X, y, l2)
        Xt, _, _ = design_matrix(test, spec, scaler)
        return _sigmoid(Xt @ beta), beta
    raise ValueError(f"unknown model {model!r}")


def metrics(preds: list[Prediction]) -> dict:
    if not preds:
        return {"n": 0}
    p = np.array([item.p for item in preds], dtype=float)
    y = np.array([item.row.win for item in preds], dtype=float)
    p = _clip_prob(p)
    logloss = float(-np.mean(y * np.log(p) + (1.0 - y) * np.log(1.0 - p)))
    brier = float(np.mean((p - y) ** 2))
    auc = _auc(p, y)
    slope = None
    if len(set(y.tolist())) > 1:
        X = np.column_stack([np.ones(len(p)), _logit(p)])
        beta = fit_logit(X, y, l2=1e-6)
        slope = float(beta[1])
    return {
        "n": int(len(preds)),
        "logloss": logloss,
        "brier": brier,
        "auc": auc,
        "cal_slope": slope,
        "mean_pred": float(p.mean()),
        "actual": float(y.mean()),
    }


def _auc(p: np.ndarray, y: np.ndarray) -> Optional[float]:
    pos = y == 1
    n_pos = int(pos.sum())
    n_neg = int(len(y) - n_pos)
    if n_pos == 0 or n_neg == 0:
        return None
    order = np.argsort(p, kind="mergesort")
    ranks = np.empty(len(p), dtype=float)
    ranks[order] = np.arange(1, len(p) + 1, dtype=float)
    # Average ranks for ties so the AUC is not biased by equal predictions.
    sorted_p = p[order]
    start = 0
    while start < len(sorted_p):
        end = start + 1
        while end < len(sorted_p) and sorted_p[end] == sorted_p[start]:
            end += 1
        if end - start > 1:
            ranks[order[start:end]] = (start + 1 + end) / 2.0
        start = end
    return float(
        (ranks[pos].sum() - n_pos * (n_pos + 1) / 2.0) / (n_pos * n_neg)
    )


def walk_forward(
    rows: list[SideRow],
    models: Iterable[str] = MODEL_NAMES,
    *,
    min_train_days: int = 5,
    l2: float = 1e-3,
):
    days = sorted({row.day for row in rows})
    predictions: dict[str, list[Prediction]] = {m: [] for m in models}
    coefs: dict[str, list[float]] = {m: [] for m in models}
    used_days: list[str] = []
    for index, day in enumerate(days):
        if index < max(1, int(min_train_days)):
            continue
        train = [row for row in rows if row.day < day]
        test = [row for row in rows if row.day == day]
        if len(train) < 50 or not test:
            continue
        used_days.append(day)
        for model in models:
            values, beta = _fit_predict(model, train, test, l2)
            predictions[model].extend(
                Prediction(row, float(value), model)
                for row, value in zip(test, values)
            )
            if beta is not None and len(beta) > 1:
                coefs[model].append(float(beta[1]))
    return predictions, coefs, used_days


# ── data loading ─────────────────────────────────────────────────────────
def _utc_day(start_ts: float) -> str:
    return datetime.fromtimestamp(float(start_ts), timezone.utc).strftime(
        "%Y-%m-%d"
    )


def load_side_rows(
    conn: sqlite3.Connection,
    checkpoint: int,
    assets: Optional[list[str]] = None,
    since: Optional[float] = None,
    until: Optional[float] = None,
    side_mode: str = "best",
    ok_only: bool = True,
):
    """Load one row per side per snapshot, with the window outcome attached.

    Outcome is taken from the official ``windows.outcome`` when the window was
    traded, otherwise reconstructed from the next window's ``priceToBeat``
    (which equals the current window's ``finalPrice`` by design).
    """
    where = ["s.checkpoint_s = ?"]
    params: list = [int(checkpoint)]
    if assets:
        placeholders = ",".join("?" for _ in assets)
        where.append(f"s.asset IN ({placeholders})")
        params.extend(assets)
    if since is not None:
        where.append("s.start_ts >= ?")
        params.append(int(since))
    if until is not None:
        where.append("s.start_ts <= ?")
        params.append(int(until))
    if ok_only:
        # Stale-feed snapshots can still contain a fair value computed from
        # old spot data; keep them out of the calibration sample by default.
        where.append("s.status = 'ok'")
    sql = f"""
        SELECT s.*,
               w.price_to_beat AS windows_p0,
               w.final_price   AS windows_final,
               w.outcome       AS windows_outcome,
               nw.price_to_beat AS next_p0
        FROM window_snapshots s
        LEFT JOIN windows w
          ON w.asset = s.asset AND w.start_ts = s.start_ts
        LEFT JOIN windows nw
          ON nw.asset = s.asset AND nw.start_ts = s.start_ts + 300
        WHERE {' AND '.join(where)}
        ORDER BY s.start_ts, s.asset
    """
    snapshots = conn.execute(sql, params).fetchall()
    rows: list[SideRow] = []
    windows: set[tuple[str, int]] = set()
    missing = 0
    disagree = 0
    for snap in snapshots:
        s = dict(snap)
        # Prefer the official Gamma p0 for the outcome; fall back to the
        # snapshot's value when Gamma never filled it.
        p0 = (
            s.get("windows_p0")
            if s.get("windows_p0") is not None
            else s.get("p0")
        )
        final = (
            s.get("windows_final")
            if s.get("windows_final") is not None
            else s.get("next_p0")
        )
        if final is None and s.get("final_price") is not None:
            final = s.get("final_price")
        if p0 is None or final is None:
            missing += 1
            continue
        p0 = float(p0)
        final = float(final)
        derived = "UP" if final >= p0 else "DOWN"
        official = s.get("windows_outcome")
        if official in ("UP", "DOWN") and official != derived:
            disagree += 1
        outcome = official if official in ("UP", "DOWN") else derived
        start_ts = int(s["start_ts"])
        day = _utc_day(start_ts)
        windows.add((str(s["asset"]).upper(), start_ts))
        side_keys = (
            ("UP", "fair_up", "up_bid", "up_ask", "up_mid",
             "up_spread", "up_depth", "up_age_s"),
            ("DOWN", "fair_down", "down_bid", "down_ask", "down_mid",
             "down_spread", "down_depth", "down_age_s"),
        )
        side_rows: list[SideRow] = []
        for (
            side,
            fair_key,
            bid_key,
            ask_key,
            mid_key,
            spread_key,
            depth_key,
            age_key,
        ) in side_keys:
            fair = s.get(fair_key)
            ask = s.get(ask_key)
            if fair is None or ask is None:
                continue
            fair = float(fair)
            ask = float(ask)
            if not (0.0 < fair < 1.0 and 0.0 < ask < 1.0):
                continue
            mid = s.get(mid_key)
            side_rows.append(
                SideRow(
                    day=day,
                    asset=str(s["asset"]).upper(),
                    start_ts=start_ts,
                    checkpoint_s=int(s["checkpoint_s"]),
                    side=side,
                    fair=fair,
                    bid=_as_float(s.get(bid_key)),
                    ask=ask,
                    mid=_as_float(mid),
                    spread=_as_float(s.get(spread_key)),
                    depth=_as_float(s.get(depth_key)),
                    age_s=_as_float(s.get(age_key)),
                    sigma=_as_float(s.get("sigma")),
                    rel_s=_as_float(s.get("rel_s")),
                    win=1 if outcome == side else 0,
                    final=final,
                    p0=p0,
                    window_key=f"{str(s['asset']).upper()}:{start_ts}",
                )
            )
        if side_mode == "best" and side_rows:
            # Mirror the strategy: keep the side with the largest raw
            # model edge. Both-side mode is better for pure calibration, but
            # "best" matches the decision the bot actually makes.
            rows.append(
                max(side_rows, key=lambda item: item.fair - item.ask)
            )
        else:
            rows.extend(side_rows)
    stats = {
        "snapshots": len(snapshots),
        "windows": len(windows),
        "side_rows": len(rows),
        "side_mode": side_mode,
        "ok_only": bool(ok_only),
        "missing_outcome": missing,
        "outcome_disagreements": disagree,
        "days": sorted({row.day for row in rows}),
    }
    return rows, stats


def _as_float(value) -> Optional[float]:
    if value is None:
        return None
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


# ── reporting ────────────────────────────────────────────────────────────
def calibration_bins(preds: list[Prediction], bins: int = 10) -> list[dict]:
    if not preds:
        return []
    p = _clip_prob([item.p for item in preds])
    y = np.array([item.row.win for item in preds], dtype=float)
    edges = np.unique(np.quantile(p, np.linspace(0.0, 1.0, bins + 1)))
    out = []
    for index in range(len(edges) - 1):
        lo, hi = edges[index], edges[index + 1]
        mask = (p >= lo) & (p <= hi if index == len(edges) - 2 else p < hi)
        if not mask.any():
            continue
        out.append(
            {
                "lo": float(lo),
                "hi": float(hi),
                "n": int(mask.sum()),
                "pred": float(p[mask].mean()),
                "actual": float(y[mask].mean()),
            }
        )
    return out


def simulate(
    preds: list[Prediction], threshold: float, fee_rate: float = 0.07
) -> dict:
    """One side per window/asset; choose the highest calibrated edge."""
    grouped: dict[tuple[str, str], list[tuple[SideRow, float]]] = defaultdict(list)
    for item in preds:
        grouped[(item.row.day, item.row.window_key)].append((item.row, item.p))
    n = 0
    wins = 0
    pnl = 0.0
    cost = 0.0
    by_day: dict[str, list[float]] = defaultdict(lambda: [0, 0.0])
    for _, items in grouped.items():
        best = None
        for row, p in items:
            ask = float(row.ask)
            fee = fee_rate * ask * (1.0 - ask)
            edge = float(p) - ask - fee
            if best is None or edge > best[0]:
                best = (edge, row, fee)
        if best is None or best[0] < threshold:
            continue
        edge, row, fee = best
        one = (1.0 if row.win else 0.0) - float(row.ask) - fee
        n += 1
        wins += int(row.win)
        pnl += one
        cost += float(row.ask) + fee
        by_day[row.day][0] += 1
        by_day[row.day][1] += one
    return {
        "threshold": float(threshold),
        "n": n,
        "win_rate": (wins / n) if n else None,
        "pnl": pnl,
        "pnl_per_share": (pnl / n) if n else None,
        "roi": (pnl / cost) if cost else None,
        "by_day": {day: {"n": v[0], "pnl": v[1]} for day, v in by_day.items()},
    }


def _fmt(value, digits: int = 4) -> str:
    if value is None:
        return "--"
    return f"{value:.{digits}f}"


def _print_metrics(predictions: dict[str, list[Prediction]]) -> None:
    print(f"{'model':14s} {'n':>5} {'logloss':>8} {'brier':>8} {'auc':>7} "
          f"{'cal_slope':>9} {'mean_pred':>9} {'actual':>7}")
    for model in MODEL_NAMES:
        preds = predictions.get(model) or []
        if not preds:
            continue
        m = metrics(preds)
        print(
            f"{model:14s} {m['n']:5d} {m['logloss']:8.4f} {m['brier']:8.4f} "
            f"{_fmt(m['auc'], 3):>7} {_fmt(m['cal_slope'], 3):>9} "
            f"{m['mean_pred']:9.3f} {m['actual']:7.3f}"
        )


def _print_bins(label: str, preds: list[Prediction], bins: int) -> None:
    table = calibration_bins(preds, bins)
    if not table:
        return
    print(f"\n{label} calibration bins")
    print(f"{'p range':>14} {'n':>5} {'pred':>7} {'actual':>7} {'diff':>7}")
    for item in table:
        print(
            f"{item['lo']:.3f}-{item['hi']:.3f} {item['n']:5d} "
            f"{item['pred']:7.3f} {item['actual']:7.3f} "
            f"{item['actual'] - item['pred']:+7.3f}"
        )


def _parse_date(value: str, *, end: bool = False) -> float:
    day = datetime.fromisoformat(value).replace(tzinfo=timezone.utc)
    ts = day.timestamp()
    return ts + 86400.0 - 1.0 if end else ts


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default=DEFAULT_DB, help="SQLite database path")
    parser.add_argument("--checkpoint", type=int, default=180,
                        help="snapshot checkpoint in seconds (default 180)")
    parser.add_argument("--assets", default="BTC,ETH",
                        help="comma-separated assets (default BTC,ETH)")
    parser.add_argument("--side-mode", choices=("best", "both"), default="best",
                        help="best=strategy-like chosen side; both=UP+DOWN rows")
    parser.add_argument("--include-non-ok", action="store_true",
                        help="include stale_feed/warming_up snapshots too")
    parser.add_argument("--since", default=None, help="UTC start date YYYY-MM-DD")
    parser.add_argument("--until", default=None, help="UTC end date YYYY-MM-DD")
    parser.add_argument("--min-train-days", type=int, default=5,
                        help="days held out before the first test day")
    parser.add_argument("--l2", type=float, default=1e-3,
                        help="L2 regularization for the logistic fits")
    parser.add_argument("--fee-rate", type=float, default=0.07,
                        help="taker fee rate (fee = rate*p*(1-p))")
    parser.add_argument("--thresholds", default="0,0.01,0.02,0.03,0.05",
                        help="comma-separated calibrated edge thresholds")
    parser.add_argument("--bins", type=int, default=10,
                        help="calibration bins for the reliability table")
    parser.add_argument("--plus", action="store_true",
                        help="also fit the stack with sigma/spread/asset/time")
    parser.add_argument("--json", action="store_true", help="print JSON")
    parser.add_argument("--list-checkpoints", action="store_true",
                        help="show available checkpoint_s values and exit")
    args = parser.parse_args(argv)

    path = Path(args.db)
    if not path.exists():
        print(f"database not found: {path}")
        return 2
    conn = sqlite3.connect(str(path))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    try:
        try:
            available = conn.execute(
                "SELECT checkpoint_s, COUNT(*) n FROM window_snapshots "
                "GROUP BY checkpoint_s ORDER BY checkpoint_s"
            ).fetchall()
        except sqlite3.OperationalError:
            print(
                "window_snapshots table not found; deploy the snapshot logger first"
            )
            return 2
        if args.list_checkpoints:
            if not available:
                print("no window_snapshots rows yet")
                return 0
            print(f"{'checkpoint_s':>12} {'rows':>8}")
            for row in available:
                print(f"{row['checkpoint_s']:>12} {row['n']:>8}")
            return 0
        if not available:
            print("no window_snapshots rows yet")
            return 1
        checkpoints = [int(row["checkpoint_s"]) for row in available]
        if args.checkpoint not in checkpoints:
            print(
                f"checkpoint {args.checkpoint}s not found; available: "
                f"{checkpoints}"
            )
            return 2

        assets = [
            item.strip().upper()
            for item in str(args.assets).split(",")
            if item.strip()
        ]
        since = _parse_date(args.since) if args.since else None
        until = _parse_date(args.until, end=True) if args.until else None
        rows, stats = load_side_rows(
            conn,
            args.checkpoint,
            assets=assets,
            since=since,
            until=until,
            side_mode=args.side_mode,
            ok_only=not args.include_non_ok,
        )
        if not rows:
            print(
                f"no usable side rows for checkpoint {args.checkpoint}s "
                f"(snapshots={stats['snapshots']}, missing_outcome="
                f"{stats['missing_outcome']})"
            )
            return 1

        models = list(MODEL_NAMES) if args.plus else [
            name for name in MODEL_NAMES if name != "stack_plus"
        ]
        predictions, coefs, used_days = walk_forward(
            rows,
            models,
            min_train_days=args.min_train_days,
            l2=args.l2,
        )
        thresholds = [
            float(item)
            for item in str(args.thresholds).split(",")
            if item.strip()
        ]
        simulations = {
            model: [
                simulate(predictions.get(model) or [], threshold, args.fee_rate)
                for threshold in thresholds
            ]
            for model in models
        }
        bins = {
            model: calibration_bins(predictions.get(model) or [], args.bins)
            for model in ("raw_fair", "stack", "stack_plus")
            if predictions.get(model)
        }
        payload = {
            "db": str(path),
            "checkpoint": int(args.checkpoint),
            "assets": assets,
            "side_mode": args.side_mode,
            "ok_only": not args.include_non_ok,
            "stats": stats,
            "test_days": used_days,
            "metrics": {
                model: metrics(predictions.get(model) or [])
                for model in models
                if predictions.get(model)
            },
            "coefs": {
                model: {
                    "n_days": len(values),
                    "mean": float(np.mean(values)) if values else None,
                    "min": float(np.min(values)) if values else None,
                    "max": float(np.max(values)) if values else None,
                }
                for model, values in coefs.items()
                if values
            },
            "simulations": simulations,
            "bins": bins,
        }
        if args.json:
            print(json.dumps(payload, indent=2, sort_keys=True))
            return 0

        print(f"db:            {path}")
        print(f"checkpoint:    {args.checkpoint}s")
        print(f"assets:        {','.join(assets)}")
        print(f"side mode:     {args.side_mode}")
        print(f"status filter: {'ok only' if not args.include_non_ok else 'all'}")
        print(
            f"snapshots:     {stats['snapshots']} "
            f"({stats['windows']} windows, {stats['side_rows']} side rows)"
        )
        print(
            f"outcome:       missing={stats['missing_outcome']} "
            f"official-vs-next-p0 disagreements={stats['outcome_disagreements']}"
        )
        print(
            f"days:          {stats['days'][0]} .. {stats['days'][-1]} "
            f"({len(stats['days'])}), test days={len(used_days)}"
        )
        print()
        _print_metrics(predictions)
        for model, values in coefs.items():
            if values:
                print(
                    f"{model:14s} logit(fair) coef over "
                    f"{len(values)} test days: mean={np.mean(values):+.3f} "
                    f"min={np.min(values):+.3f} max={np.max(values):+.3f}"
                )
        print("\ntrading simulation (one side per window/asset, fee "
              f"{args.fee_rate:g})")
        print(f"{'model':14s} {'threshold':>9} {'n':>6} {'win%':>7} "
              f"{'pnl/sh':>9} {'roi':>9} {'total':>10}")
        for model in models:
            for sim in simulations[model]:
                print(
                    f"{model:14s} {sim['threshold']:9.3f} {sim['n']:6d} "
                    f"{(sim['win_rate'] * 100 if sim['win_rate'] is not None else 0):7.1f} "
                    f"{_fmt(sim['pnl_per_share'], 4):>9} "
                    f"{(sim['roi'] * 100 if sim['roi'] is not None else 0):8.2f}% "
                    f"{sim['pnl']:+10.2f}"
                )
        for model in ("raw_fair", "stack", "stack_plus"):
            if predictions.get(model):
                _print_bins(f"{model} (OOS)", predictions[model], args.bins)
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
