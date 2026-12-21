from app.ingestion.tables import to_markdown


def test_table_markdown_preserves_rows():
    result = to_markdown([["Name", "Value"], ["A", "1"]])
    assert "| Name | Value |" in result
    assert "| A | 1 |" in result
