"""Calculate the conditioned mid-route baggage hazard."""
from core.errors import DomainError
from domain.timing_jobs import KIND, calculate


def run(conn, kind, payload):
    if kind != KIND:
        raise DomainError(422, "Unknown coach timing job")
    return calculate(conn, payload["group"], payload.get("watermark"))
