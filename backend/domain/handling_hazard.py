"""Estimate a discrete completion hazard from completed and right-censored audits."""
from hashlib import sha256
import json

from core.errors import DomainError

BIN_SECONDS = tuple(range(30, 361, 30))
BAND_BOUNDS = {"small": (1, 5), "medium": (6, 12), "large": (13, 100)}
MIN_ELIGIBLE = 12
MIN_COMPLETIONS = 8
# Below this pool size the estimate reuses the exact row-level fit (and its
# history_sha256); larger pools fingerprint the aggregated bin signature so the
# 200k-record path never sorts or ships every row.
FULL_FIT_ROW_LIMIT = 5000
INSUFFICIENT_MESSAGE = "Baggage timing needs twelve eligible observations and eight completions"


def band(bags):
    if bags <= 5:
        return "small"
    if bags <= 12:
        return "medium"
    return "large"


def build_curve(counts):
    """Build the discrete hazard curve from ``{seconds_at_risk: (total, done)}``.

    ``counts`` only needs the twelve legal 30-second grid points; the arithmetic
    is the same whether the counts came from Python rows or a SQL GROUP BY.
    """
    survivor, median_time, reserve = 1.0, None, None
    curve = []
    for seconds in BIN_SECONDS:
        at_risk = sum(total for sec, (total, _done) in counts.items() if sec >= seconds)
        if not at_risk:
            break
        complete = counts.get(seconds, (0, 0))[1]
        hazard = (complete + .5) / (at_risk + 1)
        survivor *= 1 - hazard
        curve.append({"seconds": seconds, "at_risk": at_risk, "completed": complete,
                      "conditional_hazard": round(hazard, 6), "completion_cdf": round(1 - survivor, 6)})
        if median_time is None and survivor <= .5:
            median_time = seconds
        if reserve is None and survivor <= .2:
            reserve = max(60, seconds)
    return curve, median_time, reserve


def fit(history, slot, bags):
    """Pure-Python fit over fetched audit rows (kept for direct callers/tests)."""
    same_bay = [row for row in history if row["bay"] == slot]
    pool = [row for row in same_bay if band(row["bag_count"]) == band(bags)]
    scope = "bay_and_count_band"
    if len(pool) < MIN_ELIGIBLE:
        scope = "bay_fallback"
        pool = same_bay
    if len(pool) < MIN_ELIGIBLE or sum(row["completed"] for row in pool) < MIN_COMPLETIONS:
        raise DomainError(409, INSUFFICIENT_MESSAGE)
    counts = {}
    for row in pool:
        total, done = counts.get(row["seconds_at_risk"], (0, 0))
        counts[row["seconds_at_risk"]] = (total + 1, done + int(bool(row["completed"])))
    curve, median_time, reserve = build_curve(counts)
    return {
        "method": "discrete_baggage_completion_hazard", "sample_scope": scope, "window_samples": len(pool),
        "history_sha256": sha256(json.dumps(pool, sort_keys=True).encode()).hexdigest(),
        "median_seconds": median_time, "reserve_seconds": reserve, "curve": curve,
    }


def _aggregate(conn, slot, bounds, watermark):
    """Aggregate the 30-second bins inside the chosen sample scope in the database."""
    clauses = ["bay = %s"]
    params = [slot]
    if bounds is not None:
        clauses.append("bag_count BETWEEN %s AND %s")
        params.extend(bounds)
    if watermark is not None:
        clauses.append("seq <= %s")
        params.append(watermark)
    rows = conn.execute(
        f"""
        SELECT seconds_at_risk AS sec,
               count(*) AS n,
               count(*) FILTER (WHERE completed) AS done
        FROM archived_bag_checks
        WHERE {' AND '.join(clauses)}
        GROUP BY seconds_at_risk
        """,
        params,
    ).fetchall()
    counts = {row["sec"]: (row["n"], row["done"]) for row in rows}
    total = sum(n for n, _done in counts.values())
    completed = sum(done for _n, done in counts.values())
    return counts, total, completed


def _fetch_pool_rows(conn, slot, bounds, watermark):
    """Fetch the exact pooled rows in sample_ref order for the row-level fit."""
    clauses = ["bay = %s"]
    params = [slot]
    if bounds is not None:
        clauses.append("bag_count BETWEEN %s AND %s")
        params.extend(bounds)
    if watermark is not None:
        clauses.append("seq <= %s")
        params.append(watermark)
    return conn.execute(
        f"""
        SELECT sample_ref, bay, bag_count, seconds_at_risk, completed
        FROM archived_bag_checks
        WHERE {' AND '.join(clauses)}
        ORDER BY sample_ref
        """,
        params,
    ).fetchall()


def _stats_fingerprint(scope, watermark, counts):
    """Cheap deterministic fingerprint of the pooled distribution for large sets.

    The archive is append-only, so every new sample changes a bin count (or the
    watermark); the canonical bin signature therefore tracks sample evolution.
    """
    signature = {
        "v": 1, "scope": scope, "watermark": watermark,
        "bins": [[seconds, total, done] for seconds, (total, done) in sorted(counts.items())],
    }
    return sha256(json.dumps(signature, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def fit_connection(conn, slot, bags, watermark=None):
    """Fit from PostgreSQL aggregates so 200k records stay sub-second.

    ``watermark`` is the monotonic ``archived_bag_checks.seq`` pinned when the
    estimate order was accepted; later archives are invisible to this result.
    """
    bounds = BAND_BOUNDS[band(bags)]
    counts, total, completed = _aggregate(conn, slot, bounds, watermark)
    scope = "bay_and_count_band"
    pooled_bounds = bounds
    if total < MIN_ELIGIBLE:
        scope = "bay_fallback"
        pooled_bounds = None
        counts, total, completed = _aggregate(conn, slot, None, watermark)
    if total < MIN_ELIGIBLE or completed < MIN_COMPLETIONS:
        raise DomainError(409, INSUFFICIENT_MESSAGE)

    if total <= FULL_FIT_ROW_LIMIT:
        # Small/medium pools: run the canonical row-level implementation so the
        # returned curve and history_sha256 are exactly what fit() produces.
        report = fit(_fetch_pool_rows(conn, slot, pooled_bounds, watermark), slot, bags)
    else:
        curve, median_time, reserve = build_curve(counts)
        report = {
            "method": "discrete_baggage_completion_hazard",
            "sample_scope": scope,
            "window_samples": total,
            "history_sha256": _stats_fingerprint(scope, watermark, counts),
            "median_seconds": median_time,
            "reserve_seconds": reserve,
            "curve": curve,
        }
    if watermark is not None:
        report["sample_watermark"] = watermark
    return report
