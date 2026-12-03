"""Unit and integration tests for ``excel_processor.core``."""

from __future__ import annotations

import io
import shutil
import zipfile
from pathlib import Path

import pandas as pd
import pytest

from excel_processor import core


def write_workbook(path: Path, sheets: dict[str, pd.DataFrame], title_row: bool = False) -> Path:
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        for name, frame in sheets.items():
            frame.to_excel(writer, sheet_name=name, index=False, startrow=1 if title_row else 0)
            if title_row:
                writer.sheets[name].cell(row=1, column=1, value="Отчёт за месяц")
    return path


def day_frame(rows: int = 2, offset: int = 0) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "ФИО": [f"Сотрудник {i + offset}" for i in range(rows)],
            "Подразделение": ["Отдел 1"] * rows,
            "Сумма": [100 + i + offset for i in range(rows)],
        }
    )


@pytest.fixture
def year_dir(tmp_path: Path) -> Path:
    path = tmp_path / "2024"
    path.mkdir()
    return path


@pytest.mark.parametrize(
    ("filename", "expected"),
    [
        ("ЯНВАРЬ 2024.xlsx", ("ЯНВАРЬ", 1)),
        ("Отчёт за января.xlsx", ("ЯНВАРЬ", 1)),
        ("февраль (1).xlsx", ("ФЕВРАЛЬ", 2)),
        ("МАЙ_2024.xlsx", ("МАЙ", 5)),
        ("мая 2024.xlsx", ("МАЙ", 5)),
        ("июль.xlsx", ("ИЮЛЬ", 7)),
        ("данные.xlsx", None),
    ],
)
def test_extract_month(filename: str, expected: tuple[str, int] | None) -> None:
    assert core.extract_month(filename) == expected


def test_excel_engine_by_suffix() -> None:
    assert core.excel_engine(Path("a.xls")) == "xlrd"
    assert core.excel_engine(Path("a.xlsx")) == "openpyxl"


def test_find_year_folders_filters_and_sorts(tmp_path: Path) -> None:
    for name in ("2023", "2024", "2025", "1999", "2101", "abc"):
        (tmp_path / name).mkdir()
    (tmp_path / "2022.txt").write_text("not a folder", encoding="utf-8")

    assert core.find_year_folders(tmp_path) == ["2025", "2024", "2023"]


def test_resolve_data_root_descends_single_wrapper(tmp_path: Path) -> None:
    wrapped = tmp_path / "Реестр" / "2024"
    wrapped.mkdir(parents=True)

    assert core.resolve_data_root(tmp_path) == tmp_path / "Реестр"
    assert core.resolve_data_root(tmp_path / "Реестр") == tmp_path / "Реестр"


def test_validate_directory(tmp_path: Path) -> None:
    assert core.validate_directory(str(tmp_path)) == tmp_path
    for bad in ("", "   ", str(tmp_path / "missing")):
        with pytest.raises(core.DataValidationError):
            core.validate_directory(bad)
    file_path = tmp_path / "file.txt"
    file_path.write_text("x", encoding="utf-8")
    with pytest.raises(core.DataValidationError):
        core.validate_directory(str(file_path))


@pytest.mark.parametrize("column", ["ФИО", "фио", "Ф.И.О.", "Фамилия", "full_name", "Name"])
def test_find_fio_column_variants(column: str) -> None:
    assert core.find_fio_column(pd.DataFrame({column: ["Иванов И.И."]})) == column


def test_find_fio_column_missing() -> None:
    assert core.find_fio_column(pd.DataFrame({"Дата": ["01.01.2024"], "Сумма": [10]})) is None


def test_clean_dataframe_drops_empty_and_unnamed() -> None:
    frame = pd.DataFrame(
        {
            "ФИО": ["Иванов И.И."],
            "Unnamed: 1": [None],
            "Пусто": ["   "],
            "Сумма": [10],
        }
    )

    cleaned, notes = core.clean_dataframe(frame)

    assert list(cleaned.columns) == ["ФИО", "Сумма"]
    assert notes == []


def test_clean_dataframe_warns_on_truncation() -> None:
    frame = pd.DataFrame({f"c{i}": [i] for i in range(60)})

    cleaned, notes = core.clean_dataframe(frame, max_columns=50)

    assert len(cleaned.columns) == 50
    assert any("Слишком много столбцов" in note for note in notes)


def test_process_sheet_normalizes_numeric_birth_year() -> None:
    frame = pd.DataFrame({"ФИО": ["Иванов И.И."], "Год рождения": [1990]})

    processed, notes = core.process_sheet(frame, 2024, 1, 15)

    assert processed is not None
    assert processed.loc[0, "Год рождения"] == "01.01.1990"
    assert processed.loc[0, "Дата"] == "15.01.2024"
    assert notes == []


def test_process_sheet_normalizes_date_string_birth_date() -> None:
    frame = pd.DataFrame({"ФИО": ["Иванов И.И."], "Дата рождения": ["12.05.1990"]})

    processed, _ = core.process_sheet(frame, 2024, 1, 1)

    assert processed is not None
    assert processed.loc[0, "Дата рождения"] == "12.05.1990"


def test_process_sheet_without_fio_returns_none() -> None:
    frame = pd.DataFrame({"Колонка": ["x"], "Сумма": [1]})

    processed, notes = core.process_sheet(frame, 2024, 1, 1)

    assert processed is None
    assert any("ФИО" in note for note in notes)


def test_process_file_merges_day_sheets(year_dir: Path) -> None:
    path = write_workbook(
        year_dir / "ЯНВАРЬ 2024.xlsx",
        {"1": day_frame(2), "2": day_frame(3, offset=10), "Лист1": day_frame(1)},
    )

    outcome = core.process_file(path, 2024)

    assert outcome.status == "ok"
    assert outcome.month_name == "ЯНВАРЬ"
    assert outcome.frame is not None
    assert len(outcome.frame) == 5
    assert set(outcome.frame["Дата"]) == {"01.01.2024", "02.01.2024"}
    assert pd.api.types.is_numeric_dtype(outcome.frame["Сумма"])
    assert any(issue.sheet == "Лист1" for issue in outcome.issues)


def test_process_file_detects_header_below_title_row(year_dir: Path) -> None:
    path = write_workbook(year_dir / "ЯНВАРЬ.xlsx", {"1": day_frame(2)}, title_row=True)

    outcome = core.process_file(path, 2024)

    assert outcome.status == "ok"
    assert outcome.frame is not None
    assert list(outcome.frame.columns)[:2] == ["ФИО", "Подразделение"]


def test_process_file_without_month_is_skipped(year_dir: Path) -> None:
    path = write_workbook(year_dir / "данные.xlsx", {"1": day_frame()})

    outcome = core.process_file(path, 2024)

    assert outcome.status == "skipped"
    assert outcome.issues


def test_process_file_without_numeric_sheets_is_skipped(year_dir: Path) -> None:
    path = write_workbook(year_dir / "ФЕВРАЛЬ.xlsx", {"Лист1": day_frame()})

    outcome = core.process_file(path, 2024)

    assert outcome.status == "skipped"
    assert any("нет данных" in issue.message for issue in outcome.issues)


def test_process_file_skips_invalid_day(year_dir: Path) -> None:
    path = write_workbook(year_dir / "ФЕВРАЛЬ.xlsx", {"31": day_frame(), "1": day_frame()})

    outcome = core.process_file(path, 2024)

    assert outcome.status == "ok"
    assert any(issue.sheet == "31" for issue in outcome.issues)
    assert outcome.frame is not None
    assert len(outcome.frame) == 2


def test_process_year_merges_duplicate_months_and_counts(year_dir: Path) -> None:
    write_workbook(year_dir / "ЯНВАРЬ.xlsx", {"1": day_frame(2)})
    write_workbook(year_dir / "Январь (2).xlsx", {"1": day_frame(3, offset=10)})
    write_workbook(year_dir / "мусор.xlsx", {"1": day_frame(1)})

    summary = core.process_year(year_dir, 2024)

    assert summary.processed_files == 2
    assert summary.skipped_files == 1
    assert summary.merged_months["ЯНВАРЬ"] == 2
    result = pd.read_excel(summary.results["ЯНВАРЬ"])
    assert len(result) == 5


def test_process_year_removes_stale_results(year_dir: Path) -> None:
    write_workbook(year_dir / "ЯНВАРЬ.xlsx", {"1": day_frame()})
    output = year_dir / "2024"
    output.mkdir()
    stale_month = output / "Результат_ФЕВРАЛЬ.xlsx"
    stale_report = output / "ИТОГ_2024.xlsx"
    stale_month.write_bytes(b"old")
    stale_report.write_bytes(b"old")

    summary = core.process_year(year_dir, 2024)

    assert summary.results
    assert not stale_month.exists()
    assert not stale_report.exists()


def test_process_year_without_files(year_dir: Path) -> None:
    summary = core.process_year(year_dir, 2024)

    assert summary.processed_files == 0
    assert summary.total_source_files == 0
    assert summary.issues


def test_build_report_period_is_chronological(tmp_path: Path) -> None:
    result_dir = tmp_path / "2024"
    result_dir.mkdir()
    pd.DataFrame({"ФИО": ["A"], "Дата": ["31.01.2024"]}).to_excel(result_dir / "Результат_ЯНВАРЬ.xlsx", index=False)
    pd.DataFrame({"ФИО": ["B"], "Дата": ["03.02.2024"]}).to_excel(result_dir / "Результат_ФЕВРАЛЬ.xlsx", index=False)

    report = core.build_report(result_dir, 2024)

    assert report.path is not None
    assert report.rows == 2
    assert report.period_start == "31.01.2024"
    assert report.period_end == "03.02.2024"
    saved = pd.read_excel(report.path)
    assert list(saved["Дата"]) == ["31.01.2024", "03.02.2024"]


def test_build_report_without_results(tmp_path: Path) -> None:
    report = core.build_report(tmp_path / "2024", 2024)

    assert report.path is None
    assert report.issues


def test_extract_zip_single_root_and_unsafe_member(tmp_path: Path) -> None:
    sentinel = "zip_slip_should_not_exist_9f3.txt"
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("Реестр/2024/ЯНВАРЬ.xlsx", b"data")
        archive.writestr(f"../{sentinel}", b"data")

    extracted = core.extract_zip(buffer.getvalue(), "upload.zip")
    try:
        root = core.resolve_data_root(extracted)
        assert root.name == "Реестр"
        assert core.find_year_folders(root) == ["2024"]
        assert not (extracted.parent / sentinel).exists()
    finally:
        shutil.rmtree(extracted, ignore_errors=True)
        leaked = extracted.parent / sentinel
        if leaked.exists():
            leaked.unlink()


def test_validate_excel_file(tmp_path: Path) -> None:
    assert core.validate_excel_file(tmp_path / "missing.xlsx") == (False, "Файл не существует")
    wrong = tmp_path / "data.csv"
    wrong.write_text("a,b", encoding="utf-8")
    ok, message = core.validate_excel_file(wrong)
    assert ok is False
    assert "Неподдерживаемое расширение" in message
    good = write_workbook(tmp_path / "good.xlsx", {"1": day_frame(1)})
    assert core.validate_excel_file(good) == (True, "OK")


def test_month_order() -> None:
    assert core.month_order(["МАРТ", "ЯНВАРЬ", "ДЕКАБРЬ"]) == ["ЯНВАРЬ", "МАРТ", "ДЕКАБРЬ"]
