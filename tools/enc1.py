#!/usr/bin/env python3
"""ENC1 envelope encryption — the agreed spec (2026-12-03):
MAGIC "ENC1" (4B) + version byte 0x01 + salt 16B + IV 16B + AES-256-CBC
ciphertext + HMAC-SHA256 (32B) over everything before it.
Separate enc/mac keys from ONE passphrase via PBKDF2-HMAC-SHA256 with
labels "enc"/"mac". Version 0x00 = legacy (not produced here).
AES runs through the openssl CLI; everything else is Python stdlib.
The passphrase is read from ~/.ssh/tracker-backup.passphrase (never printed).
"""
import hashlib
import hmac as hmac_mod
import os
import subprocess
import sys

MAGIC = b"ENC1"
VERSION = 0x01
ITERS = 600_000
PASS_FILE = os.path.expanduser("~/.ssh/tracker-backup.passphrase")


def _passphrase() -> bytes:
    env = os.environ.get("BACKUP_PASSPHRASE")
    if env:
        return env.encode().strip()
    with open(PASS_FILE, "rb") as f:
        return f.read().strip()


def _keys(salt: bytes):
    pw = _passphrase()
    enc_key = hashlib.pbkdf2_hmac("sha256", pw, salt + b"|enc|", ITERS, 32)
    mac_key = hashlib.pbkdf2_hmac("sha256", pw, salt + b"|mac|", ITERS, 32)
    return enc_key, mac_key


def _aes(crypt_in: bytes, key: bytes, iv: bytes, decrypt: bool) -> bytes:
    cmd = ["openssl", "enc", "-aes-256-cbc", "-K", key.hex(), "-iv", iv.hex()]
    if decrypt:
        cmd.append("-d")
    p = subprocess.run(cmd, input=crypt_in, capture_output=True)
    if p.returncode != 0:
        raise RuntimeError("openssl failed: " + p.stderr.decode(errors="replace")[:200])
    return p.stdout


def encrypt_bytes(plain: bytes) -> bytes:
    salt = os.urandom(16)
    iv = os.urandom(16)
    enc_key, mac_key = _keys(salt)
    ct = _aes(plain, enc_key, iv, decrypt=False)
    body = MAGIC + bytes([VERSION]) + salt + iv + ct
    tag = hmac_mod.new(mac_key, body, hashlib.sha256).digest()
    return body + tag


def decrypt_bytes(blob: bytes) -> bytes:
    if len(blob) < 4 + 1 + 16 + 16 + 32 or blob[:4] != MAGIC:
        raise ValueError("not an ENC1 file")
    version = blob[4]
    if version == 0x00:
        raise ValueError("legacy version 0x00 — decrypt-as-is not supported here")
    if version != VERSION:
        raise ValueError(f"unsupported version {version}")
    salt = blob[5:21]
    iv = blob[21:37]
    ct = blob[37:-32]
    tag = blob[-32:]
    enc_key, mac_key = _keys(salt)
    expected = hmac_mod.new(mac_key, blob[:-32], hashlib.sha256).digest()
    if not hmac_mod.compare_digest(tag, expected):
        raise ValueError("HMAC verification FAILED — aborting")
    return _aes(ct, enc_key, iv, decrypt=True)


def encrypt_file(src: str, dst: str) -> None:
    with open(src, "rb") as f:
        plain = f.read()
    with open(dst, "wb") as f:
        f.write(encrypt_bytes(plain))


def decrypt_file(src: str, dst: str) -> None:
    with open(src, "rb") as f:
        blob = f.read()
    plain = decrypt_bytes(blob)
    with open(dst, "wb") as f:
        f.write(plain)


if __name__ == "__main__":
    # self-test: round-trip on random data + tamper detection
    sample = os.urandom(100_000) + b"\nAmazon Egypt tracker test line\n" * 50
    blob = encrypt_bytes(sample)
    assert decrypt_bytes(blob) == sample, "round-trip mismatch"
    bad = bytearray(blob)
    bad[40] ^= 0x01
    try:
        decrypt_bytes(bytes(bad))
        print("FAIL: tampered blob decrypted")
        sys.exit(1)
    except ValueError:
        pass
    print("ENC1 self-test OK: round-trip identical, tamper detected, size", len(blob))
