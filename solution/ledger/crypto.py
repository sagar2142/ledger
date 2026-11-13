"""PII protection at rest.

Two keys are derived from one 32-byte master secret:

* an HMAC-SHA256 key for the *blind index* on phone numbers. ``phone_hash`` is
  deterministic, so events can be matched to leads with an equality join, but it
  is keyed: the Indian mobile space is only ~4e9 numbers, so a plain SHA-256 could
  be reversed by brute force in minutes. Without the key the hash is useless.
* an AES-256-GCM key (random 96-bit nonce per value, authenticated) for reversible
  encryption of every field the schema marks ``"pii": true``. Ops still needs the
  customer's name and number to actually call them; reporting never needs to decrypt.
  The field name is bound in as associated data, so a ciphertext cannot be moved
  from one column to another undetected. (Fernet was the first choice but measured
  ~90us/value here vs ~5us for a reused AESGCM object.)

The master secret comes from ``LEDGER_SECRET`` (base64) or a key file kept
outside the database. A fingerprint of the key is stored in the DB so that
opening a database with the wrong key fails loudly instead of silently turning
every event into an orphan.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import os
import secrets
import sys
from pathlib import Path

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

TOKEN_PREFIX = "g1:"  # versioned so the scheme can be rotated later


class KeyMaterialError(RuntimeError):
    pass


def _derive(master: bytes, label: bytes) -> bytes:
    return hmac.new(master, label, hashlib.sha256).digest()


class BlindIndex:
    """Keyed, deterministic phone index: HMAC-SHA256 truncated to 128 bits (collision odds
    over ~4e9 numbers are negligible), stored as a 16-byte BLOB to keep the ledger and its
    join small. Holds only the index key, so it can be shipped to parser worker processes."""

    def __init__(self, key: bytes):
        self.key = key
        self._cache: dict[str, bytes] = {}

    def __call__(self, canonical_phone: str) -> bytes:
        h = self._cache.get(canonical_phone)
        if h is None:
            if len(self._cache) > 1_000_000:  # bound memory on very large runs
                self._cache.clear()
            h = hmac.new(self.key, canonical_phone.encode(), hashlib.sha256).digest()[:16]
            self._cache[canonical_phone] = h
        return h


class PiiVault:
    def __init__(self, master: bytes):
        if len(master) < 32:
            raise KeyMaterialError("master secret must be at least 32 bytes")
        self.phone_index = BlindIndex(_derive(master, b"ledger/phone-blind-index/v1"))
        self._aead = AESGCM(_derive(master, b"ledger/pii-encryption/v1"))
        self.fingerprint = _derive(master, b"ledger/key-fingerprint/v1").hex()[:16]

    def encrypt(self, value: str, field: str) -> str:
        nonce = secrets.token_bytes(12)
        ct = self._aead.encrypt(nonce, value.encode("utf-8"), field.encode("utf-8"))
        return TOKEN_PREFIX + base64.b64encode(nonce + ct).decode("ascii")

    def decrypt(self, token: str, field: str) -> str:
        if not token.startswith(TOKEN_PREFIX):
            raise KeyMaterialError("unknown PII token format")
        raw = base64.b64decode(token[len(TOKEN_PREFIX):])
        return self._aead.decrypt(raw[:12], raw[12:], field.encode("utf-8")).decode("utf-8")

    # ----------------------------------------------------------------- loading

    @classmethod
    def load(cls, key_file: Path) -> "PiiVault":
        env = os.environ.get("LEDGER_SECRET")
        if env:
            return cls(base64.b64decode(env))
        if key_file.exists():
            return cls(base64.b64decode(key_file.read_text().strip()))
        key_file.parent.mkdir(parents=True, exist_ok=True)
        key_file.write_text(base64.b64encode(secrets.token_bytes(32)).decode() + "\n")
        try:
            os.chmod(key_file, 0o600)
        except OSError:  # pragma: no cover - best effort on Windows
            pass
        print(f"[ledger] generated new master key at {key_file} (set LEDGER_SECRET in production)",
              file=sys.stderr)
        return cls(base64.b64decode(key_file.read_text().strip()))
