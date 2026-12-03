#!/usr/bin/env python3
"""Integrity check for the encrypted backup — runs inside GitHub Actions.
Decrypts every data/<name>.enc and verifies SHA-256 + size against
manifest.json (HMAC is verified inside decrypt). On success writes
meta/last-integrity-check.json (plaintext status only). Exits non-zero on
any mismatch so the Actions run shows red.
The passphrase comes from the BACKUP_PASSPHRASE environment variable
(an Actions secret); it is never printed.
"""
import hashlib
import json
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from enc1 import decrypt_bytes  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def main():
    with open(os.path.join(ROOT, "manifest.json")) as f:
        manifest = json.load(f)
    checked = 0
    for entry in manifest["files"]:
        path = os.path.join(ROOT, "data", entry["name"] + ".enc")
        with open(path, "rb") as f:
            plain = decrypt_bytes(f.read())
        sha = hashlib.sha256(plain).hexdigest()
        if sha != entry["sha256"] or len(plain) != entry["size"]:
            print(f"VERIFY FAILED: {entry['name']}")
            sys.exit(1)
        checked += 1
    os.makedirs(os.path.join(ROOT, "meta"), exist_ok=True)
    status = {
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "files": checked,
        "ok": True,
        "manifest_generated_at": manifest.get("generated_at"),
    }
    with open(os.path.join(ROOT, "meta", "last-integrity-check.json"), "w") as f:
        json.dump(status, f, indent=2)
    print(f"integrity OK: {checked} files decrypted and hash-matched")


if __name__ == "__main__":
    main()
