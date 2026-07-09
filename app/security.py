import hashlib
import hmac
import json
import secrets
import time


def generate_secret() -> str:
    """Generate a random per-subscription signing secret."""
    return secrets.token_hex(32)


def sign_payload(secret: str, body: bytes, timestamp: int | None = None) -> tuple[str, int]:
    """
    Build an HMAC-SHA256 signature over `timestamp.body`, the same scheme used
    by Stripe/Svix-style webhook systems. Returns (signature_header, timestamp).

    Subscribers verify by recomputing the HMAC with their shared secret and
    comparing with hmac.compare_digest, plus rejecting stale timestamps to
    prevent replay attacks.
    """
    if timestamp is None:
        timestamp = int(time.time())
    signed_content = f"{timestamp}.{body.decode('utf-8')}"
    digest = hmac.new(secret.encode("utf-8"), signed_content.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"t={timestamp},v1={digest}", timestamp


def verify_signature(secret: str, body: bytes, header: str, tolerance_seconds: int = 300) -> bool:
    """Reference implementation subscribers can use to verify a PulseHook payload."""
    try:
        parts = dict(p.split("=", 1) for p in header.split(","))
        timestamp = int(parts["t"])
        signature = parts["v1"]
    except (KeyError, ValueError):
        return False

    if abs(time.time() - timestamp) > tolerance_seconds:
        return False

    signed_content = f"{timestamp}.{body.decode('utf-8')}"
    expected = hmac.new(secret.encode("utf-8"), signed_content.encode("utf-8"), hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature)


def canonical_body(event_type: str, payload: dict, delivery_id: str) -> bytes:
    """Deterministic JSON body sent to subscribers, includes the delivery id
    so it can double as the idempotency key on the receiving end."""
    return json.dumps(
        {"event_type": event_type, "payload": payload, "delivery_id": delivery_id},
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
