"""
Kalshi API authentication — request signing, with an RSA or an Ed25519 key.
Generates the three required headers for every authenticated request.
"""
from __future__ import annotations

import base64
import time
from functools import lru_cache
from pathlib import Path

import config


@lru_cache(maxsize=1)
def _load_private_key():
    """Load the private key from its PEM file (once; parsing an RSA one takes ~70ms)."""
    from cryptography.hazmat.primitives.serialization import load_pem_private_key

    key_path = config.KALSHI_PRIVATE_KEY_PATH
    if not key_path:
        return None
    pem_data = Path(key_path).read_bytes()
    return load_pem_private_key(pem_data, password=None)


def sign_request(method: str, path: str) -> dict[str, str]:
    """
    Generate Kalshi auth headers for a request.

    Args:
        method: HTTP method (GET, POST, DELETE, etc.)
        path: Request path (e.g. /trade-api/v2/markets)

    Returns:
        Dict with KALSHI-ACCESS-KEY, KALSHI-ACCESS-SIGNATURE, KALSHI-ACCESS-TIMESTAMP headers.
    """
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives.asymmetric.padding import PSS, MGF1
    from cryptography.hazmat.primitives.hashes import SHA256

    private_key = _load_private_key()
    if not private_key:
        raise ValueError("Kalshi private key not configured (set KALSHI_PRIVATE_KEY_PATH)")

    timestamp_ms = str(int(time.time() * 1000))
    message = f"{timestamp_ms}{method.upper()}{path}"

    if isinstance(private_key, Ed25519PrivateKey):
        signature = private_key.sign(message.encode())
    else:
        signature = private_key.sign(
            message.encode(),
            PSS(mgf=MGF1(SHA256()), salt_length=SHA256.digest_size),
            SHA256(),
        )

    return {
        "KALSHI-ACCESS-KEY": config.KALSHI_API_KEY_ID,
        "KALSHI-ACCESS-SIGNATURE": base64.b64encode(signature).decode(),
        "KALSHI-ACCESS-TIMESTAMP": timestamp_ms,
    }


def auth_headers(method: str, path: str) -> dict[str, str]:
    """Convenience wrapper — returns empty dict if no key configured."""
    if not config.KALSHI_API_KEY_ID or not config.KALSHI_PRIVATE_KEY_PATH:
        return {}
    return sign_request(method, path)
