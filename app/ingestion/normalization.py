"""Conservative, reproducible Unicode/text normalization."""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from typing import Literal


# U+200C/U+200D are required for Indic conjuncts and emoji shaping. Other
# format characters are removed by policy below because they are invisible
# layout controls, not linguistic content.
PRESERVED_FORMAT_CHARACTERS = {"\u200c", "\u200d", "\u061c"}
REMOVED_FORMAT_CHARACTERS = {
    "\ufeff",  # BOM / zero-width no-break space
    "\u00ad",  # soft hyphen
    # Bidi embedding/isolate/override and pop controls.
    "\u061c", "\u200e", "\u200f", "\u202a", "\u202b", "\u202c",
    "\u202d", "\u202e", "\u2066", "\u2067", "\u2068", "\u2069",
}
REMOVED_FORMAT_CHARACTERS_WITHOUT_SOFT_HYPHEN = REMOVED_FORMAT_CHARACTERS - {"\u00ad"}


@dataclass(frozen=True)
class NormalizationConfig:
    unicode_form: Literal["NFC", "NFD", "NFKC", "NFKD"] = "NFC"
    remove_soft_hyphen: bool = True
    remove_control_characters: bool = True
    collapse_whitespace: bool = True
    trim_lines: bool = True
    normalize_equivalent_punctuation: bool = True
    preserve_indic_digits: bool = True


_EQUIVALENT_PUNCTUATION = str.maketrans({
    "\u2018": "'", "\u2019": "'", "\u201c": '"', "\u201d": '"',
    "\u2013": "-", "\u2014": "-", "\u2212": "-", "\u00a0": " ",
})


def normalize_text(text: str, config: NormalizationConfig | None = None) -> str:
    if not isinstance(text, str):
        raise TypeError("text must be a string")
    options = config or NormalizationConfig()
    normalized = unicodedata.normalize(options.unicode_form, text)
    if options.normalize_equivalent_punctuation:
        normalized = normalized.translate(_EQUIVALENT_PUNCTUATION)
    if not options.preserve_indic_digits:
        normalized = "".join(
            str(unicodedata.digit(char)) if unicodedata.category(char) == "Nd" else char
            for char in normalized
        )
    if options.remove_soft_hyphen:
        normalized = normalized.replace("\u00ad", "")
    normalized = normalized.replace("\r\n", "\n").replace("\r", "\n")
    lines = normalized.split("\n")
    output = []
    for line in lines:
        if options.remove_control_characters:
            line = "".join(
                char for char in line
                if char in "\t" or char in PRESERVED_FORMAT_CHARACTERS
                or (char not in (REMOVED_FORMAT_CHARACTERS if options.remove_soft_hyphen
                                 else REMOVED_FORMAT_CHARACTERS_WITHOUT_SOFT_HYPHEN)
                    and unicodedata.category(char) not in {"Cc", "Cf"})
            )
        if options.collapse_whitespace:
            line = re.sub(r"[ \t\f\v]+", " ", line)
        if options.trim_lines:
            line = line.strip()
        output.append(line)
    return "\n".join(output)
