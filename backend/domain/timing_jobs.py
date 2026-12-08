"""Attach discrete completion estimates to one compartment and scheduled stop."""
from psycopg.types.json import Jsonb

from core.errors import DomainError
from domain.bag_manifest import find
from domain.coach_book import stop
from domain.handling_hazard import fit_connection

KIND = "forecast_mid_hatch_check"


def archive(conn, data):
    return conn.execute(
        """
        INSERT INTO archived_bag_checks(sample_ref,bay,bag_count,seconds_at_risk,completed)
        VALUES(%s,%s,%s,%s,%s) RETURNING *
        """, (data.sample_ref, data.bay, data.bag_count, data.seconds_at_risk, data.completed),
    ).fetchone()


def bay_watermark(conn, bay):
    """Monotonic archive boundary for one bay: every later insert has a larger seq."""
    return conn.execute(
        "SELECT COALESCE(MAX(seq), 0) AS watermark FROM archived_bag_checks WHERE bay=%s",
        (bay,),
    ).fetchone()["watermark"]


def _estimate_key(code, watermark, idempotency_key):
    # An explicit client key identifies the same order across retries.  Without
    # one, the order is identified by the group plus the exact sample snapshot
    # it was accepted against, so a bare retry collapses to the same job while
    # newly archived checks open the next estimate.
    if idempotency_key:
        return f"{code}|key={idempotency_key}"
    return f"{code}|wm={watermark}"


def submit(conn, code, idempotency_key=None):
    consignment = find(conn, code)
    key = idempotency_key.strip() if isinstance(idempotency_key, str) and idempotency_key.strip() else None
    watermark = bay_watermark(conn, consignment["bay"])
    estimate_key = _estimate_key(code, watermark, key)
    payload = {"group": code, "watermark": watermark}
    if key:
        payload["idempotency_key"] = key

    # Fast path for a retry of an already accepted order: the unique estimate_key
    # makes the insert below race-safe as well.
    existing = conn.execute(
        "SELECT id, kind, status FROM jobs WHERE estimate_key=%s", (estimate_key,),
    ).fetchone()
    if existing is not None:
        return {"id": existing["id"], "kind": existing["kind"], "status": existing["status"], "reused": True}

    job = conn.execute(
        """
        INSERT INTO jobs (kind, payload, estimate_key)
        VALUES (%s, %s, %s)
        ON CONFLICT (estimate_key) DO NOTHING
        RETURNING id, kind, status
        """,
        (KIND, Jsonb(payload), estimate_key),
    ).fetchone()
    if job is None:
        winner = conn.execute(
            "SELECT id, kind, status FROM jobs WHERE estimate_key=%s", (estimate_key,),
        ).fetchone()
        return {"id": winner["id"], "kind": winner["kind"], "status": winner["status"], "reused": True}
    return {"id": job["id"], "kind": job["kind"], "status": job["status"], "reused": False}


def calculate(conn, code, watermark=None):
    consignment = find(conn, code)
    middle = stop(conn, consignment["trip"], consignment["middle_stop"])
    # The worker passes the watermark pinned at acceptance; direct callers may
    # omit it to fit against the whole archive.
    report = fit_connection(conn, consignment["bay"], consignment["declared_bags"], watermark)
    dwell = int((middle["departure_at"] - middle["arrival_at"]).total_seconds())
    reserve = report["reserve_seconds"]
    return {"group": code, "bay": consignment["bay"], "stop": middle["stop_code"],
            "available_seconds": dwell,
            "finding": "ready" if reserve is not None and reserve <= dwell else "hold",
            **report}


def require(conn, code, job_id):
    job = conn.execute("SELECT kind,status,result FROM jobs WHERE id=%s", (job_id,)).fetchone()
    if not job or job["kind"] != KIND or job["status"] != "succeeded":
        raise DomainError(409, "A completed baggage handling estimate is required")
    result = job["result"]
    if result["group"] != code or result["finding"] != "ready":
        raise DomainError(409, "Scheduled stop is shorter than the required baggage check window")
    return result["reserve_seconds"]
