from app.csv_utils import parse_and_validate_csv


def test_empty_csv_rejected():
    rows, issues = parse_and_validate_csv(b"", max_rows=20)
    assert rows == []
    assert any("empty" in i.message.lower() for i in issues)


def test_missing_required_columns():
    csv_bytes = b"foo,bar\nx,y\n"
    rows, issues = parse_and_validate_csv(csv_bytes, max_rows=20)
    assert len(rows) == 1
    assert any("missing required" in i.message.lower() for i in issues)


def test_max_rows_enforced():
    header = "name,address,phone\n"
    body = "".join([f"h{i},a{i},p{i}\n" for i in range(1, 25)])
    rows, issues = parse_and_validate_csv((header + body).encode("utf-8"), max_rows=20)
    assert len(rows) == 20
    assert any("exceeds maximum" in i.message.lower() for i in issues)


