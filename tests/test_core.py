"""Unit tests for the Excel processing core in ``app2_0``.

Only pure helpers are exercised here: they do not require a running
Streamlit server. Importing ``app2_0`` is safe because all UI calls live
in ``main()``.
"""

import re
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

import app2_0
from app2_0 import (
    CONFIG,
    ExcelFileProcessor,
    clean_dataframe,
    find_fio_column,
    find_year_folders,
    validate_directory,
    validate_excel_file,
)


def _month_processor() -> ExcelFileProcessor:
    """Build a processor without touching Streamlit session state."""
    processor = object.__new__(ExcelFileProcessor)
    processor.month_pattern = re.compile("|".join(CONFIG["MONTHS"].keys()))
    return processor


def test_config_has_all_months() -> None:
    assert list(CONFIG["MONTHS"].values()) == list(range(1, 13))
    assert CONFIG["KEY_COLUMN"] == "ФИО"
    assert ".xlsx" in CONFIG["ALLOWED_EXTENSIONS"]


@pytest.mark.parametrize(
    "column",
    ["ФИО", "фио", "Ф.И.О.", "Фамилия", "full_name", "Name"],
)
def test_find_fio_column_variants(column: str) -> None:
    assert find_fio_column(pd.DataFrame({column: ["Иванов И.И."]})) == column


def test_find_fio_column_missing_returns_none() -> None:
    df = pd.DataFrame({"Дата": [date(2024, 1, 1)], "Сумма": [10]})
    assert find_fio_column(df) is None


def test_clean_dataframe_drops_empty_and_unnamed_columns() -> None:
    df = pd.DataFrame(
        {
            "ФИО": ["Иванов И.И."],
            "Unnamed: 1": [None],
            "Пусто": [""],
            "Сумма": [10],
        }
    )

    cleaned = clean_dataframe(df)

    assert list(cleaned.columns) == ["ФИО", "Сумма"]
    assert cleaned.iloc[0]["ФИО"] == "Иванов И.И."


def test_clean_dataframe_keeps_empty_dataframe_unchanged() -> None:
    df = pd.DataFrame()
    assert clean_dataframe(df).empty


def test_validate_excel_file_missing(tmp_path) -> None:
    ok, message = validate_excel_file(tmp_path / "nope.xlsx")
    assert ok is False
    assert "не существует" in message


def test_validate_excel_file_rejects_wrong_extension(tmp_path) -> None:
    path = tmp_path / "data.csv"
    path.write_text("a,b", encoding="utf-8")
    ok, message = validate_excel_file(path)
    assert ok is False
    assert "Неподдерживаемое расширение" in message


def test_validate_excel_file_rejects_broken_xlsx(tmp_path) -> None:
    path = tmp_path / "broken.xlsx"
    path.write_text("not a zip", encoding="utf-8")
    ok, message = validate_excel_file(path)
    assert ok is False
    assert "Неверный формат" in message


def test_validate_excel_file_accepts_real_xlsx(tmp_path) -> None:
    path = tmp_path / "ok.xlsx"
    pd.DataFrame({"ФИО": ["Иванов И.И."], "Сумма": [10]}).to_excel(path, index=False)

    ok, message = validate_excel_file(path)

    assert ok is True
    assert message == "OK"


def test_find_year_folders_sorted_desc_and_filtered(tmp_path) -> None:
    for name in ("2023", "2024", "2025", "1999", "2101", "abc"):
        (tmp_path / name).mkdir()
    (tmp_path / "2022.txt").write_text("file, not folder", encoding="utf-8")

    assert find_year_folders(tmp_path) == ["2025", "2024", "2023"]


def test_validate_directory_returns_path(tmp_path) -> None:
    assert validate_directory(str(tmp_path)) == tmp_path


@pytest.mark.parametrize(
    ("filename", "expected"),
    [
        ("ЯНВАРЬ 2024.xlsx", ("ЯНВАРЬ", 1)),
        ("февраль (1).xlsx", ("ФЕВРАЛЬ", 2)),
        ("Март.xlsx", ("МАРТ", 3)),
        ("unknown.xlsx", None),
    ],
)
def test_extract_month_from_filename(filename: str, expected) -> None:
    assert _month_processor().extract_month_from_filename(filename) == expected


def test_no_top_level_streamlit_calls() -> None:
    """All Streamlit UI must stay inside main()/render functions."""
    source = Path(app2_0.__file__).read_text(encoding="utf-8")
    assert [line for line in source.splitlines() if line.startswith("st.")] == []
