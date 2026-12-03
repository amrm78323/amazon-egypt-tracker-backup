# Amazon Egypt Tracker — encrypted backup

Public repository, **encrypted data**: every file under `data/` is an ENC1
envelope (AES-256-CBC + HMAC-SHA256, keys derived from one passphrase via
PBKDF2-HMAC-SHA256 with separate "enc"/"mac" labels). Nothing readable is
stored here without the passphrase.

`manifest.json` is plaintext on purpose: it lists each original file name,
its size, and the SHA-256 of its *plaintext*, so a restore can be verified
byte-for-byte after decryption.

Restore: `restore.py` from the tracker backup tooling (decrypts `data/*.enc`
into an output directory and checks every SHA-256 against this manifest).
