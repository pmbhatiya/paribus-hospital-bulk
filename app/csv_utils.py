from __future__ import annotations

import csv
import io
from dataclasses import dataclass
from typing import Optional

from .schemas import CsvValidationIssue


REQUIRED_COLUMNS = ("name", "address")
OPTIONAL_COLUMNS = ("phone",)
ALL_COLUMNS = REQUIRED_COLUMNS + OPTIONAL_COLUMNS


@dataclass(frozen=True)
class ParsedHospitalRow:
    row_number: int  # 1-based, excluding header
    name: str
    address: str
    phone: Optional[str]


def _normalize_header(fieldnames: list[str] | None) -> list[str]:
    if not fieldnames:
        return []
    return [f.strip().lower() for f in fieldnames if f is not None]


def parse_and_validate_csv(
    raw_bytes: bytes, *, max_rows: int = 20
) -> tuple[list[ParsedHospitalRow], list[CsvValidationIssue]]:
    """
    Parses bytes as CSV (UTF-8 / UTF-8 with BOM) and validates:
    - Must have header containing name,address (phone optional)
    - Max rows
    - name/address must be present and non-empty
    """
    issues: list[CsvValidationIssue] = []

    try:
        text = raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        return [], [CsvValidationIssue(message="CSV must be UTF-8 encoded.")]

    if not text.strip():
        return [], [CsvValidationIssue(message="CSV is empty.")]

    reader = csv.DictReader(io.StringIO(text))
    header = _normalize_header(reader.fieldnames)

    if not header:
        return [], [CsvValidationIssue(message="CSV must contain a header row.")]

    missing = [c for c in REQUIRED_COLUMNS if c not in header]
    if missing:
        issues.append(
            CsvValidationIssue(
                message=f"Missing required column(s): {', '.join(missing)}"
            )
        )

    unknown = [c for c in header if c not in ALL_COLUMNS]
    if unknown:
        issues.append(
            CsvValidationIssue(message=f"Unknown column(s): {', '.join(unknown)}")
        )

    # Re-create a reader that maps original keys but we will access them case-insensitively.
    rows: list[ParsedHospitalRow] = []

    def get_field(row: dict[str, str] | None, name: str) -> str:
        if not row:
            return ""
        for k, v in row.items():
            if k is None:
                continue
            if k.strip().lower() == name:
                return (v or "").strip()
        return ""

    for idx, row in enumerate(reader, start=1):
        if idx > max_rows:
            issues.append(
                CsvValidationIssue(
                    row=None,
                    message=f"CSV exceeds maximum size: {max_rows} hospitals.",
                )
            )
            break

        name = get_field(row, "name")
        address = get_field(row, "address")
        phone_raw = get_field(row, "phone")
        phone = phone_raw if phone_raw else None

        if not name:
            issues.append(
                CsvValidationIssue(row=idx, field="name", message="Name is required.")
            )
        if not address:
            issues.append(
                CsvValidationIssue(
                    row=idx, field="address", message="Address is required."
                )
            )

        rows.append(
            ParsedHospitalRow(
                row_number=idx,
                name=name,
                address=address,
                phone=phone,
            )
        )

    if not rows:
        issues.append(CsvValidationIssue(message="No hospital rows found."))

    return rows, issues


