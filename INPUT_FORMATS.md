# Input formats and parsing

The ingestion API accepts these file formats:

| Format | Parsing |
|---|---|
| PDF | Native text extraction; OCR for scanned pages/images |
| DOC/DOCX | Document text, paragraphs, tables and embedded images |
| PPTX | Slide text, images and OCR for image-only slides |
| TXT/Markdown | Encoding detection and text parsing |
| CSV/JSON/XML/HTML | Structured parsing followed by text extraction |
| XLSX/RTF/ODT/EPUB/WARC | Format-specific parser when its dependency is installed |
| PNG/JPEG/TIFF | Image inspection and OCR |
| MediaWiki/BZ2 | Wiki markup cleanup and text extraction |

## Small processing flow

1. Validate the file type, size and content.
2. Detect the format from file content and extension.
3. Select the matching parser.
4. Extract page/slide/paragraph text and tables.
5. Run OCR for scanned or image-only content when enabled.
6. Normalize, detect language, split into sentences and persist results.

Unsupported formats or missing optional parser dependencies return an explicit
failure; they are not silently treated as plain text.

## Supported languages

The language registry is the source of truth for upload, website crawling,
OCR, language detection, normalization and the UI. The built-in registry
currently supports:

| Code | Language | Script |
|---|---|---|
| `as` | Assamese | Bengali |
| `bn` | Bengali | Bengali |
| `en` | English | Latin |
| `gu` | Gujarati | Gujarati |
| `hi` | Hindi | Devanagari |
| `kn` | Kannada | Kannada |
| `ml` | Malayalam | Malayalam |
| `mr` | Marathi | Devanagari |
| `or` | Odia | Odia |
| `pa` | Punjabi | Gurmukhi |
| `ta` | Tamil | Tamil |
| `te` | Telugu | Telugu |
| `ur` | Urdu | Arabic |

Languages can also be added or updated through the runtime language registry;
new registry entries are used without changing parser code. Hindi and Marathi
share Devanagari, while Assamese and Bengali share the Bengali script, so
language hints and registry keywords are used when script alone is ambiguous.
