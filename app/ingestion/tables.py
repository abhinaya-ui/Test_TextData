from __future__ import annotations

import logging
import hashlib
import re
from pathlib import Path
from typing import Any, Optional

try:
    import pymupdf
except ImportError:  # Optional until PDF table extraction is requested.
    pymupdf = None
try:
    import pdfplumber
except ImportError:  # Optional until PDF table extraction is requested.
    pdfplumber = None

logger = logging.getLogger(__name__)


def structured_table(rows: list[list[str]], *, page_number: int,
                    table_index: int, source: str) -> dict:
    """Return lossless structured table data plus a readable rendering."""
    raw_rows = [
        ["" if cell is None else str(cell) for cell in (row if isinstance(row, (list, tuple)) else [row])]
        for row in (rows or [])
    ]
    normalized = normalize_table(rows)
    raw_text = "\n".join("\t".join(row) for row in raw_rows)
    header = "\x1f".join(normalized[0]) if normalized else ""
    table_id = hashlib.sha1(
        f"{header}|{len(normalized[0]) if normalized else 0}".encode("utf-8")
    ).hexdigest()[:16]
    return {
        "table_id": table_id,
        "table_index": table_index,
        "page_number": page_number,
        "source": source,
        "rows": normalized,
        "columns": len(normalized[0]) if normalized else 0,
        "raw_text": raw_text,
        "markdown": to_markdown(normalized),
        "confidence": 0.8 if is_valid_table(normalized) else 0.0,
    }

def normalize_cell(value: Optional[str]) -> str:
    """
    Normalize individual table cells.

    Why:
    PDF extraction engines frequently introduce unnecessary spaces,
    tabs, and line breaks. Normalization makes extracted data consistent.
    """

    if value is None:
        return ""

    return re.sub(r"\s+", " ", str(value)).strip()


def normalize_table(rows: Any) -> list[list[str]]:
    """
    Convert extracted table data into a consistent rectangular matrix.

    Why:
    Different PDF extraction engines can return rows with different
    column counts. A rectangular matrix is required for reliable
    database storage and Markdown conversion.

    Empty cells are preserved because they may represent merged
    cells or missing values in the original document.
    """

    if not rows:
        return []

    normalized: list[list[str]] = []

    for row in rows:

        if row is None:
            continue

        if not isinstance(row, (list, tuple)):
            row = [row]

        normalized.append([
            normalize_cell(cell)
            for cell in row
        ])

    if not normalized:
        return []

    # Remove only completely empty boundary rows.
    # Interior empty rows may represent intentional table spacing.
    while normalized and not any(normalized[0]):
        normalized.pop(0)

    while normalized and not any(normalized[-1]):
        normalized.pop()

    if not normalized:
        return []

    # Every row must have the same number of columns.
    width = max(len(row) for row in normalized)

    normalized = [
        row + [""] * (width - len(row))
        for row in normalized
    ]

    return normalized

def is_valid_table(rows: list[list[str]]) -> bool:
    """
    Check whether extracted data contains a usable table.

    Why:
    PDF extraction engines sometimes identify paragraphs or isolated
    text blocks as tables. This validation removes obvious false positives.
    """

    if len(rows) < 2:
        return False

    if not rows[0]:
        return False

    column_count = len(rows[0])

    if column_count < 2:
        return False

    # A usable table should contain meaningful information
    # across more than one row.
    populated_rows = sum(
        1 for row in rows
        if any(cell for cell in row)
    )

    if populated_rows < 2:
        return False

    populated_cells = sum(
        1 for row in rows
        for cell in row
        if cell
    )

    return populated_cells >= 2


def table_signature(rows: list[list[str]]) -> tuple:
    """
    Generate a normalized signature for duplicate detection.

    Why:
    pdfplumber and PyMuPDF may identify the same table independently.
    Comparing normalized cell contents prevents duplicate storage.
    """

    return tuple(
        tuple(
            normalize_cell(cell).casefold()
            for cell in row
        )
        for row in rows
    )


def remove_duplicate_tables(
    tables: list[list[list[str]]],
) -> list[list[list[str]]]:
    """
    Remove duplicate tables while preserving extraction order.

    Why:
    Both extraction engines can return identical tables.
    We retain the first occurrence to avoid duplicate database records.
    """

    unique_tables: list[list[list[str]]] = []
    seen: set[tuple] = set()

    for table in tables:

        signature = table_signature(table)

        if not signature or signature in seen:
            continue

        seen.add(signature)
        unique_tables.append(table)

    return unique_tables


def extract_with_pdfplumber(
    page: pdfplumber.page.Page,
) -> list[list[list[str]]]:
    """
    Extract tables using multiple pdfplumber strategies.

    Why:
    PDF documents do not follow a universal table layout.

    Lines:
        Suitable for tables with visible borders.

    Mixed:
        Suitable for tables with partially visible borders.

    Text:
        Suitable for tables aligned using text positions.

    We try multiple strategies because a single strategy
    cannot reliably identify every PDF table.
    """

    strategies = [
        {
            "vertical_strategy": "lines",
            "horizontal_strategy": "lines",
        },
        {
            "vertical_strategy": "lines",
            "horizontal_strategy": "text",
        },
        {
            "vertical_strategy": "text",
            "horizontal_strategy": "lines",
        },
        {
            "vertical_strategy": "text",
            "horizontal_strategy": "text",
            "min_words_vertical": 3,
            "min_words_horizontal": 1,
        },
    ]

    tables: list[list[list[str]]] = []

    for strategy_index, settings in enumerate(strategies, start=1):

        try:
            extracted_tables = page.extract_tables(
                table_settings=settings
            )

            for extracted in extracted_tables or []:

                normalized = normalize_table(extracted)

                if is_valid_table(normalized):
                    tables.append(normalized)

        except Exception:
            logger.exception(
                "pdfplumber extraction strategy %s failed on page %s",
                strategy_index,
                page.page_number,
            )

    return remove_duplicate_tables(tables)

def extract_with_pymupdf(
    page: pymupdf.Page,
) -> list[list[list[str]]]:
    """
    Extract tables using PyMuPDF.

    Why:
    PyMuPDF provides another independent table detection mechanism.
    It can identify tables that pdfplumber misses.

    Both engines are used because PDF table layouts vary significantly.
    """

    tables: list[list[list[str]]] = []

    try:

        finder = page.find_tables()

        for table in finder.tables:

            extracted = table.extract()

            normalized = normalize_table(extracted)

            if is_valid_table(normalized):
                tables.append(normalized)

    except Exception:
        logger.exception(
            "PyMuPDF table extraction failed on page %s",
            page.number + 1,
        )

    return remove_duplicate_tables(tables)

def extract_tables(
    pdf_path: str | Path,
    page_number: int,
) -> list[list[list[str]]]:
    """
    Extract all unique tables from one PDF page.

    Returns:
        [
            [
                ["Header 1", "Header 2"],
                ["Value 1", "Value 2"]
            ]
        ]

    Why:
    The ingestion pipeline processes documents page by page.
    This function maintains the existing interface expected by
    processing.py and preserves compatibility with database storage.

    Both PDF extraction engines are attempted, and duplicate results
    are removed before returning the final table collection.
    """

    if (
        isinstance(page_number, bool)
        or not isinstance(page_number, int)
        or page_number < 1
    ):
        raise ValueError("Page number must be a positive integer.")

    path = Path(pdf_path)

    if not path.exists() or not path.is_file():
        raise FileNotFoundError(f"PDF file not found: {path}")

    if path.suffix.lower() != ".pdf":
        raise ValueError("Only PDF files are supported.")
    if pdfplumber is None and pymupdf is None:
        raise RuntimeError("PDF table extraction requires pdfplumber or pymupdf")

    results: list[list[list[str]]] = []

    # Open pdfplumber once for the requested page.
    try:

        if pdfplumber is None:
            raise RuntimeError("pdfplumber is not installed")
        with pdfplumber.open(path) as pdf:

            if page_number > len(pdf.pages):
                raise ValueError(
                    f"Page number {page_number} exceeds "
                    f"PDF length of {len(pdf.pages)} pages."
                )

            page = pdf.pages[page_number - 1]

            results.extend(
                extract_with_pdfplumber(page)
            )

    except ValueError:
        raise

    except Exception as exc:
        logger.exception(
            "Failed to process pdfplumber tables on page %s",
            page_number,
        )

        raise RuntimeError(
            f"pdfplumber failed on page {page_number}: {exc}"
        ) from exc

    # Open PyMuPDF once for the requested page.
    try:

        if pymupdf is None:
            raise RuntimeError("pymupdf is not installed")
        with pymupdf.open(path) as pdf:

            if page_number > len(pdf):
                raise ValueError(
                    f"Page number {page_number} exceeds "
                    f"PDF length of {len(pdf)} pages."
                )

            page = pdf.load_page(page_number - 1)

            results.extend(
                extract_with_pymupdf(page)
            )

    except ValueError:
        raise

    except Exception as exc:
        logger.exception(
            "Failed to process PyMuPDF tables on page %s",
            page_number,
        )

        raise RuntimeError(
            f"PyMuPDF failed on page {page_number}: {exc}"
        ) from exc

    # Remove duplicates returned by the two independent engines.
    unique_tables = remove_duplicate_tables(results)

    logger.info(
        "Table extraction completed: page=%s tables=%s",
        page_number,
        len(unique_tables),
    )

    return unique_tables


# Maintain compatibility with existing callers.
extract_page_tables = extract_tables


def to_markdown(rows: Any) -> str:
    """
    Convert a normalized table into Markdown.

    Why:
    Markdown provides a readable representation of extracted tables
    for storage, inspection, and downstream RAG processing.

    Special characters are escaped to prevent Markdown formatting
    from breaking.
    """

    rows = normalize_table(rows)

    if not rows:
        return ""

    def render(row: list[str]) -> str:

        cells = []

        for cell in row:

            # Escape backslashes before escaping Markdown separators.
            cell = cell.replace("\\", "\\\\")
            cell = cell.replace("|", "\\|")

            cells.append(cell)

        return "| " + " | ".join(cells) + " |"

    header = render(rows[0])

    # Markdown requires a separator after its header row.
    separator = render([
        "---"
        for _ in rows[0]
    ])

    body = [
        render(row)
        for row in rows[1:]
    ]

    return "\n".join([
        header,
        separator,
        *body,
    ])


def extract_pdf_tables(
    pdf_path: str | Path,
) -> dict[int, list[str]]:
    """
    Extract tables from every page of a PDF.

    Returns:
        {
            1: ["Markdown table"],
            2: ["Markdown table"]
        }

    Why:
    This provides a document-level interface for callers that
    need all extracted tables instead of processing individual pages.
    """

    path = Path(pdf_path)

    if not path.exists() or not path.is_file():
        raise FileNotFoundError(f"PDF file not found: {path}")

    total_pages = 0

    if pdfplumber is None:
        raise RuntimeError("pdfplumber is not installed")
    with pdfplumber.open(path) as pdf:
        total_pages = len(pdf.pages)

    all_tables: dict[int, list[str]] = {}

    for page_number in range(1, total_pages + 1):

        tables = extract_tables(
            path,
            page_number,
        )

        if tables:

            all_tables[page_number] = [
                to_markdown(table)
                for table in tables
            ]

    return all_tables


if __name__ == "__main__":

    import argparse

    parser = argparse.ArgumentParser(
        description="Extract tables from a PDF document."
    )

    parser.add_argument(
        "pdf_path",
        help="Path to the PDF document.",
    )

    args = parser.parse_args()

    extracted_tables = extract_pdf_tables(args.pdf_path)

    for page_number, tables in extracted_tables.items():

        print(f"\nPAGE {page_number}")

        for index, table in enumerate(tables, start=1):

            print(f"\nTABLE {index}")
            print(table)
