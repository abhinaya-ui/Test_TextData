"""Conservative detection of known legacy Indic PDF font encodings."""

from __future__ import annotations

import re


_KNOWN_FAMILIES = {
    "kruti dev": re.compile(r"(?:^|[ _-])kruti[ _-]?dev\d*(?:$|[ _-])", re.I),
    "devlys": re.compile(r"(?:^|[ _-])devlys\d*(?:$|[ _-])", re.I),
    "chanakya": re.compile(r"(?:^|[ _-])chanakya\d*(?:$|[ _-])", re.I),
    "shusha": re.compile(r"(?:^|[ _-])shusha\d*(?:$|[ _-])", re.I),
}


def detect_legacy_fonts(page) -> dict:
    """Return evidence only when a known family is present in page fonts.

    A family name alone is not treated as proof of corruption. We require the
    font to expose a non-Unicode/custom encoding signal where PyMuPDF provides
    it; otherwise the result is ``suspected=False`` and native text remains
    eligible.
    """
    try:
        fonts = list(page.get_fonts(full=True) or [])
    except Exception:
        return {"suspected": False, "fonts": [], "reason": None}
    matches = []
    for font in fonts:
        values = [str(value or "") for value in font]
        family = next((value for value in values if any(pattern.search(value) for pattern in _KNOWN_FAMILIES.values())), None)
        if not family:
            continue
        encoding = next((value for value in values if value.lower() in {"identity-h", "identity-v", "custom", "unicode", "winansi"}), "")
        # Legacy Hindi fonts are most often custom/WinAnsi encoded. Identity
        # CIDs are common in modern Unicode PDFs and are not enough evidence.
        suspicious_encoding = encoding.casefold() in {"custom", "winansi"} or not encoding
        if suspicious_encoding:
            matches.append({"family": family, "encoding": encoding or "unknown"})
    return {
        "suspected": bool(matches), "fonts": matches,
        "reason": "known legacy Indic family with non-Unicode/custom encoding" if matches else None,
    }
