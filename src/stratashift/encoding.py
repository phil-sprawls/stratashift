"""Legacy Enterprise Text Encoding Helper (UTF-8 -> Windows-1252 -> Latin-1).

Enterprise SAS scripts on Windows network drives (`H:\\`, `\\\\server\\share\\`) frequently
contain CP1252 / Latin-1 bytes (currency symbols like `£`/`€`, accented names like `café`,
or Windows smart quotes). Naive `read_text(encoding='utf-8', errors='replace')` silently
corrupts those characters into U+FFFD (`\ufffd`), breaking string literal parity.

`decode_legacy_bytes` and `read_legacy_text` preserve exact legacy characters across
UTF-16 BOM, UTF-8 BOM, strict UTF-8, Windows-1252 (CP1252), and Latin-1.
"""

from __future__ import annotations

from pathlib import Path


def decode_legacy_bytes(raw: bytes) -> str:
    """Decode raw bytes preserving UTF-16, UTF-8, Windows-1252, and Latin-1 characters cleanly."""
    if not raw:
        return ""
    if raw.startswith((b"\xff\xfe", b"\xfe\xff")):
        return raw.decode("utf-16", errors="replace")
    if raw.startswith(b"\xef\xbb\xbf"):
        return raw.decode("utf-8-sig", errors="replace")
    # Heuristic for UTF-16 without BOM
    if b"\x00" in raw[:200] and (b"\x00<\x00" in raw[:400] or raw[:200].count(b"\x00") > len(raw[:200]) // 4):
        try:
            return raw.decode("utf-16")
        except UnicodeDecodeError:
            pass
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        pass
    try:
        return raw.decode("cp1252")
    except UnicodeDecodeError:
        return raw.decode("latin-1")


def read_legacy_text(path: Path) -> str:
    """Read a legacy SAS / schedule / config file without corrupting Windows-1252 characters."""
    return decode_legacy_bytes(Path(path).read_bytes())
