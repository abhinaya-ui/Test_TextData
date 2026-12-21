"""Bounded, confidence-aware byte decoding shared by text-like parsers."""
from __future__ import annotations

from dataclasses import dataclass
import re

@dataclass(frozen=True)
class DecodedBytes:
    text: str
    encoding: str
    confidence: float
    errors: tuple[str, ...] = ()

def decode_bytes(data: bytes, *, declared: str | None = None, minimum_confidence: float = 0.55) -> DecodedBytes:
    candidates: list[tuple[str, float]] = []
    if declared:
        candidates.append((declared.lower().replace('_', '-'), 1.0))
    if data.startswith(b'\xef\xbb\xbf'):
        candidates.append(('utf-8-sig', 1.0))
    elif data.startswith((b'\xff\xfe', b'\xfe\xff')):
        candidates.append(('utf-16', 1.0))
    try:
        from charset_normalizer import from_bytes
        best = from_bytes(data).best()
        if best is not None:
            candidates.append((best.encoding or 'utf-8', float(best.percent_coherence or 0) / 100.0))
    except ImportError:
        pass
    candidates.extend((('utf-8-sig', 0.99), ('utf-16', 0.85)))
    failures: list[str] = []
    seen: set[str] = set()
    for encoding, confidence in candidates:
        if encoding in seen:
            continue
        seen.add(encoding)
        try:
            text = data.decode(encoding, errors='strict')
        except (UnicodeDecodeError, LookupError) as exc:
            failures.append(f'{encoding}: {exc}')
            continue
        controls = sum(1 for ch in text if ord(ch) < 32 and ch not in '\n\r\t')
        if controls / max(1, len(text)) > 0.02:
            failures.append(f'{encoding}: excessive control characters')
            continue
        warnings = tuple(failures) + ((f'low encoding confidence: {confidence:.2f}',) if confidence < minimum_confidence else ())
        return DecodedBytes(text, encoding, confidence, warnings)
    raise UnicodeDecodeError('unknown', data, 0, len(data), 'no safe decoding candidate')

def html_declared_charset(data: bytes) -> str | None:
    sample = data[:65536].decode('ascii', errors='ignore')
    match = re.search(r'<meta[^>]+charset\s*=\s*["\']?\s*([\w.-]+)', sample, re.I)
    if match:
        return match.group(1)
    match = re.search(r'content-type[^>]+charset\s*=\s*([\w.-]+)', sample, re.I)
    return match.group(1) if match else None
