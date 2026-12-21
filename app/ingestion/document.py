from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pymupdf

logger = logging.getLogger(__name__)


class PDFExtractionError(Exception):
    """Raised when a PDF cannot be inspected or extracted safely."""


def _open_pdf(pdf_path: str | Path) -> pymupdf.Document:
    """
    Open and validate a PDF document.

    Why:
    Centralizes PDF validation so every extraction operation
    handles missing, invalid, and corrupted PDFs consistently.
    """

    path = Path(pdf_path)

    if not path.exists():
        raise PDFExtractionError(f"PDF file does not exist: {path}")

    if not path.is_file():
        raise PDFExtractionError(f"PDF path is not a file: {path}")

    if path.suffix.lower() != ".pdf":
        raise PDFExtractionError("Only PDF files are supported.")

    try:
        document = pymupdf.open(str(path))

        if document.is_closed:
            raise PDFExtractionError("Unable to open PDF document.")

        # Password-protected PDFs require a separate password workflow.
        if document.needs_pass:
            document.close()
            raise PDFExtractionError(
                "Password-protected PDFs are not supported."
            )

        if document.page_count < 1:
            document.close()
            raise PDFExtractionError("PDF contains no pages.")

        return document

    except PDFExtractionError:
        raise

    except Exception as exc:
        logger.error("Failed to open PDF: %s", type(exc).__name__)

        raise PDFExtractionError(
            f"Unable to open or read PDF: {exc}"
        ) from exc


def _validate_page_number(
    document: pymupdf.Document,
    page_number: int,
) -> int:
    """
    Validate page numbers and convert them to zero-based indexes.

    Why:
    Our application uses page numbers starting from 1,
    whereas PyMuPDF uses indexes starting from 0.
    """

    if isinstance(page_number, bool) or not isinstance(page_number, int):
        raise ValueError("Page number must be an integer.")

    if page_number < 1 or page_number > document.page_count:
        raise ValueError(
            f"Invalid page number {page_number}. "
            f"PDF contains {document.page_count} pages."
        )

    return page_number - 1


def inspect_pdf(path: str | Path) -> int:
    """
    Inspect a PDF and return its total page count.

    Why:
    Page discovery happens before ingestion so workers know
    how many pages need processing.
    """

    document = _open_pdf(path)

    try:
        return document.page_count

    finally:
        document.close()


def extract_native_page(
    pdf_path: str | Path,
    page_number: int,
) -> tuple[str, list[tuple]]:
    """
    Extract native text and image references from a PDF page.

    Why:
    Native extraction is faster than OCR when a PDF already
    contains selectable text.

    Image references are returned separately because scanned
    PDFs may contain embedded images requiring OCR.
    """

    document = _open_pdf(pdf_path)

    try:
        page_index = _validate_page_number(document, page_number)
        page = document.load_page(page_index)

        # sort=True attempts to return text in reading order.
        text = page.get_text("text", sort=True)

        # Retrieve image references without extracting image bytes.
        images = page.get_images(full=True)

        return text, images

    except Exception as exc:
        if isinstance(exc, (ValueError, PDFExtractionError)):
            raise

        raise PDFExtractionError(
            f"Failed to extract page {page_number}: {exc}"
        ) from exc

    finally:
        document.close()


def render_page(
    pdf_path: str | Path,
    page_number: int,
    dpi: int,
) -> bytes:
    """
    Render a PDF page into PNG image bytes.

    Why:
    Image-only PDFs do not contain selectable text.
    Rendering converts their pages into images for OCR processing.
    """

    if (
        isinstance(dpi, bool)
        or not isinstance(dpi, int)
        or dpi < 72
        or dpi > 600
    ):
        raise ValueError("DPI must be an integer between 72 and 600.")

    document = _open_pdf(pdf_path)

    try:
        page_index = _validate_page_number(document, page_number)
        page = document.load_page(page_index)

        # alpha=False avoids generating an unnecessary transparency channel.
        pixmap = page.get_pixmap(
            dpi=dpi,
            alpha=False,
        )

        return pixmap.tobytes("png")

    except Exception as exc:
        if isinstance(exc, (ValueError, PDFExtractionError)):
            raise

        raise PDFExtractionError(
            f"Failed to render page {page_number}: {exc}"
        ) from exc

    finally:
        document.close()


def extract_embedded_images(
    pdf_path: str | Path,
    page_number: int,
) -> list[tuple[bytes, str]]:
    """
    Extract unique embedded images from a PDF page.

    Why:
    Scanned PDFs often store page content as embedded images.
    Extracting those images directly can avoid rendering the
    entire page again.

    Duplicate image references are ignored using xref identifiers.
    """

    document = _open_pdf(pdf_path)

    try:
        page_index = _validate_page_number(document, page_number)
        page = document.load_page(page_index)

        images: list[tuple[bytes, str]] = []
        seen: set[int] = set()

        for image_info in page.get_images(full=True):
            xref = image_info[0]

            # Avoid extracting the same embedded image more than once.
            if xref in seen:
                continue

            seen.add(xref)

            try:
                extracted: dict[str, Any] = document.extract_image(xref)

                image_bytes = extracted.get("image")

                if not image_bytes:
                    logger.warning(
                        "Empty embedded image: page=%s xref=%s",
                        page_number,
                        xref,
                    )
                    continue

                extension = extracted.get("ext", "png")

                images.append((image_bytes, extension))

            except Exception as exc:
                logger.error("Failed to extract image: page=%s error=%s", page_number, type(exc).__name__)
                raise

        return images

    except Exception as exc:
        if isinstance(exc, (ValueError, PDFExtractionError)):
            raise

        raise PDFExtractionError(
            f"Failed to extract images from page {page_number}: {exc}"
        ) from exc

    finally:
        document.close()
