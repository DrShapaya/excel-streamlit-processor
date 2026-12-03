"""Core Excel processing logic.

The module deliberately has no Streamlit dependency so it can be tested and
reused (CLI, Tkinter build, future services).
"""

from __future__ import annotations

import logging
import re
import tempfile
import zipfile
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Iterable

import pandas as pd

CONFIG = {
    "KEY_COLUMN": "ФИО",
    "MAX_COLUMNS": 50,
    "MAX_FILE_SIZE_MB": 50,
    "ALLOWED_EXTENSIONS": (".xlsx", ".xls"),
    "MONTHS": {
        "ЯНВАРЬ": 1,
        "ФЕВРАЛЬ": 2,
        "МАРТ": 3,
        "АПРЕЛЬ": 4,
        "МАЙ": 5,
        "ИЮНЬ": 6,
        "ИЮЛЬ": 7,
        "АВГУСТ": 8,
        "СЕНТЯБРЬ": 9,
        "ОКТЯБРЬ": 10,
        "НОЯБРЬ": 11,
        "ДЕКАБРЬ": 12,
    },
}

logger = logging.getLogger("excel_processor")


def configure_logging(log_path: Path | None = None) -> None:
    """Configure the package logger once (file and console)."""
    package_logger = logging.getLogger("excel_processor")
    if package_logger.handlers:
        return
    package_logger.setLevel(logging.INFO)
    formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
    file_handler = logging.FileHandler(log_path or Path("excel_processor.log"), encoding="utf-8")
    file_handler.setFormatter(formatter)
    package_logger.addHandler(file_handler)
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)
    package_logger.addHandler(console_handler)
    package_logger.propagate = False


# Stems cover nominative and genitive forms ("январь", "января", ...).
_MONTH_ALIASES: tuple[tuple[str, str, int], ...] = (
    ("январ", "ЯНВАРЬ", 1),
    ("феврал", "ФЕВРАЛЬ", 2),
    ("март", "МАРТ", 3),
    ("апрел", "АПРЕЛЬ", 4),
    ("май", "МАЙ", 5),
    ("мая", "МАЙ", 5),
    ("июн", "ИЮНЬ", 6),
    ("июл", "ИЮЛЬ", 7),
    ("август", "АВГУСТ", 8),
    ("сентябр", "СЕНТЯБРЬ", 9),
    ("октябр", "ОКТЯБРЬ", 10),
    ("ноябр", "НОЯБРЬ", 11),
    ("декабр", "ДЕКАБРЬ", 12),
)
_MONTH_PATTERNS = tuple(
    (re.compile(rf"(?<![А-ЯЁ]){alias}", re.IGNORECASE), name, number) for alias, name, number in _MONTH_ALIASES
)

_FIO_PATTERNS = (
    re.compile(r"^фио$", re.IGNORECASE),
    re.compile(r"фио", re.IGNORECASE),
    re.compile(r"ф\.?\s*и\.?\s*о", re.IGNORECASE),
    re.compile(r"фам(илия)?", re.IGNORECASE),
    re.compile(r"full.?name", re.IGNORECASE),
    re.compile(r"^name$", re.IGNORECASE),
)

_FIO_HINTS = (re.compile(r"фио", re.IGNORECASE), re.compile(r"ф\.?\s*и\.?\s*о", re.IGNORECASE))
_EMPTY_VALUES = {"", "nan", "NaN", "None", "null", "NULL", "N/A"}
_SKIP_DIRS = {"__MACOSX"}


class DataValidationError(ValueError):
    """Raised when the input path or year folder is invalid."""


@dataclass
class Issue:
    """A user-facing processing problem."""

    level: str  # "info" | "warning" | "error"
    message: str
    file: str | None = None
    sheet: str | None = None

    def label(self) -> str:
        parts = [p for p in (self.file, self.sheet) if p]
        return f"{' / '.join(parts)}: {self.message}" if parts else self.message


@dataclass
class FileOutcome:
    """Result of processing one source workbook."""

    path: Path
    status: str  # "ok" | "skipped"
    month_name: str | None = None
    month_num: int | None = None
    frame: pd.DataFrame | None = None
    issues: list[Issue] = field(default_factory=list)


@dataclass
class ProcessingSummary:
    """Result of processing all workbooks in a year folder."""

    year: int
    output_dir: Path | None = None
    total_source_files: int = 0
    processed_files: int = 0
    skipped_files: int = 0
    results: dict[str, Path] = field(default_factory=dict)
    merged_months: dict[str, int] = field(default_factory=dict)
    issues: list[Issue] = field(default_factory=list)

    @property
    def month_count(self) -> int:
        return len(self.results)


@dataclass
class ReportResult:
    """Result of building the annual report."""

    path: Path | None = None
    rows: int = 0
    columns: int = 0
    period_start: str | None = None
    period_end: str | None = None
    files: list[str] = field(default_factory=list)
    issues: list[Issue] = field(default_factory=list)


def extract_month(filename: str) -> tuple[str, int] | None:
    """Return (canonical month name, month number) or None.

    Supports Russian nominative and genitive forms, e.g. "Январь 2024.xlsx"
    and "Отчёт за января.xlsx".
    """
    stem = Path(filename).stem.split("(")[0].strip()
    matches: list[tuple[int, str, int]] = []
    for pattern, name, number in _MONTH_PATTERNS:
        match = pattern.search(stem)
        if match:
            matches.append((match.start(), name, number))
    if not matches:
        return None
    _, name, number = min(matches, key=lambda item: item[0])
    return name, number


def is_year_folder(path: Path) -> bool:
    return path.is_dir() and path.name.isdigit() and len(path.name) == 4 and 2000 <= int(path.name) <= 2100


def _child_dirs(base_dir: Path) -> list[Path]:
    return sorted(
        p for p in base_dir.iterdir() if p.is_dir() and not p.name.startswith(".") and p.name not in _SKIP_DIRS
    )


def find_year_folders(base_dir: Path) -> list[str]:
    """Return year folder names (descending). Raises on unreadable paths."""
    return sorted((p.name for p in base_dir.iterdir() if is_year_folder(p)), reverse=True)


def resolve_data_root(base_dir: Path) -> Path:
    """Descend into a single wrapper folder (common ZIP layout).

    ``Реестр/2024/...`` becomes ``Реестр``; ``2024/...`` stays as is.
    """
    current = Path(base_dir)
    for _ in range(2):
        if find_year_folders(current):
            return current
        children = _child_dirs(current)
        if len(children) != 1:
            break
        current = children[0]
    return current


def validate_directory(base_dir_input: str) -> Path:
    """Validate a user-supplied directory and return it as a Path."""
    if not base_dir_input or not base_dir_input.strip():
        raise DataValidationError("Путь к директории не может быть пустым")
    base_dir = Path(base_dir_input.strip()).expanduser()
    if not base_dir.exists():
        raise DataValidationError(f"Директория не существует: {base_dir}")
    if not base_dir.is_dir():
        raise DataValidationError(f"Путь не является директорией: {base_dir}")
    return base_dir


def list_excel_files(year_dir: Path) -> list[Path]:
    """Return supported Excel files in a folder (case-insensitive)."""
    if not year_dir.exists():
        return []
    return sorted(p for p in year_dir.iterdir() if p.is_file() and p.suffix.lower() in CONFIG["ALLOWED_EXTENSIONS"])


def excel_engine(path: Path) -> str:
    return "xlrd" if path.suffix.lower() == ".xls" else "openpyxl"


def validate_excel_file(file_path: Path) -> tuple[bool, str]:
    """Check file existence, size and extension."""
    try:
        if not file_path.exists() or not file_path.is_file():
            return False, "Файл не существует"
        size_mb = file_path.stat().st_size / (1024 * 1024)
        if size_mb > CONFIG["MAX_FILE_SIZE_MB"]:
            return False, f"Файл слишком большой ({size_mb:.1f} MB > {CONFIG['MAX_FILE_SIZE_MB']} MB)"
        if file_path.suffix.lower() not in CONFIG["ALLOWED_EXTENSIONS"]:
            return False, f"Неподдерживаемое расширение: {file_path.suffix}"
        return True, "OK"
    except OSError as exc:  # pragma: no cover - filesystem race
        return False, f"Ошибка доступа к файлу: {exc}"


def find_fio_column(df: pd.DataFrame) -> str | None:
    """Find the full-name column, preferring the canonical ``ФИО``."""
    for column in df.columns:
        if str(column).strip().upper() == CONFIG["KEY_COLUMN"]:
            return column
    for pattern in _FIO_PATTERNS:
        for column in df.columns:
            if pattern.search(str(column)):
                return column
    return None


def clean_dataframe(df: pd.DataFrame, max_columns: int | None = None) -> tuple[pd.DataFrame, list[str]]:
    """Drop empty/unnamed columns and rows; warn about truncation.

    Returns the cleaned frame and human-readable notes.
    """
    notes: list[str] = []
    limit = CONFIG["MAX_COLUMNS"] if max_columns is None else max_columns
    if df.empty:
        return df, notes

    df = df.dropna(axis=1, how="all")
    unnamed = df.columns.astype(str).str.contains(r"^Unnamed", case=False, na=False)
    df = df.loc[:, ~unnamed]

    for column in list(df.columns):
        series = df[column]
        if pd.api.types.is_numeric_dtype(series) or pd.api.types.is_datetime64_any_dtype(series):
            continue
        text = series.astype("string").str.strip().fillna("")
        if text.eq("").all():
            df = df.drop(columns=[column])

    df = df.dropna(how="all")

    if len(df.columns) > limit:
        notes.append(f"Слишком много столбцов ({len(df.columns)}), оставлены первые {limit}")
        df = df.iloc[:, :limit]

    return df, notes


def _normalize_birth_dates(df: pd.DataFrame) -> pd.DataFrame:
    """Normalize columns containing "рожд" to dd.mm.yyyy without 1970 drift.

    Excel often stores a year of birth as a number (1990). ``pd.to_datetime``
    would treat that number as nanoseconds, so 4-digit values are parsed as
    years explicitly.
    """
    for column in [c for c in df.columns if "рожд" in str(c).lower()]:
        series = df[column]
        if pd.api.types.is_numeric_dtype(series):
            text = series.astype("Int64").astype("string")
        else:
            text = series.astype("string").str.strip()

        years = text.str.fullmatch(r"\d{4}").fillna(False).astype(bool)
        parsed = pd.Series(pd.NaT, index=df.index, dtype="datetime64[ns]")
        if years.any():
            parsed.loc[years] = pd.to_datetime(text.loc[years], format="%Y", errors="coerce")
        rest = ~years
        if rest.any():
            parsed.loc[rest] = pd.to_datetime(text.loc[rest], errors="coerce", dayfirst=True)

        formatted = parsed.dt.strftime("%d.%m.%Y")
        df[column] = formatted.where(parsed.notna(), text)
    return df


def process_sheet(
    sheet_df: pd.DataFrame,
    year: int,
    month_num: int,
    day: int,
    max_columns: int | None = None,
) -> tuple[pd.DataFrame | None, list[str]]:
    """Clean one day sheet and add the ``Дата`` column."""
    notes: list[str] = []
    df, clean_notes = clean_dataframe(sheet_df, max_columns)
    notes.extend(clean_notes)

    if df.empty:
        return None, [*notes, "лист пуст после очистки"]

    fio_column = find_fio_column(df)
    if not fio_column:
        return None, [*notes, "не найдена колонка ФИО"]

    df[fio_column] = df[fio_column].astype("string").str.strip()
    df = df[~df[fio_column].fillna("").isin(_EMPTY_VALUES)]
    if df.empty:
        return None, [*notes, "нет строк с заполненным ФИО"]

    df = _normalize_birth_dates(df)
    df["Дата"] = datetime(year, month_num, day).strftime("%d.%m.%Y")
    return df, notes


def _detect_header_row(excel: pd.ExcelFile, sheet_name: str) -> int:
    """Find the header row by looking for a ФИО-like cell in the first rows."""
    try:
        preview = pd.read_excel(excel, sheet_name=sheet_name, header=None, nrows=20)
    except Exception:
        return 0
    for index in range(len(preview)):
        row = preview.iloc[index].astype("string").fillna("")
        if any(hint.search(str(value)) for value in row for hint in _FIO_HINTS):
            return index
    return 0


def _read_sheet(excel: pd.ExcelFile, sheet_name: str) -> pd.DataFrame:
    header = _detect_header_row(excel, sheet_name)
    return pd.read_excel(excel, sheet_name=sheet_name, header=header)


def process_file(file_path: Path, year: int, max_columns: int | None = None) -> FileOutcome:
    """Process one workbook: all numeric day sheets merged into a month frame."""
    issues: list[Issue] = []
    valid, message = validate_excel_file(file_path)
    if not valid:
        issues.append(Issue("error", message, file=file_path.name))
        return FileOutcome(path=file_path, status="skipped", issues=issues)

    month_info = extract_month(file_path.name)
    if not month_info:
        issues.append(Issue("warning", "не удалось определить месяц из названия", file=file_path.name))
        return FileOutcome(path=file_path, status="skipped", issues=issues)

    month_name, month_num = month_info
    logger.info("Обработка файла %s (месяц %s)", file_path.name, month_name)
    frames: list[pd.DataFrame] = []

    try:
        with pd.ExcelFile(file_path, engine=excel_engine(file_path)) as excel:
            for sheet_name in excel.sheet_names:
                if not str(sheet_name).isdigit():
                    issues.append(Issue("info", "пропущен лист без номера дня", file=file_path.name, sheet=sheet_name))
                    continue
                day = int(sheet_name)
                try:
                    datetime(year, month_num, day)
                except ValueError:
                    issues.append(
                        Issue("warning", "некорректная дата для этого месяца", file=file_path.name, sheet=sheet_name)
                    )
                    continue

                try:
                    sheet_df = _read_sheet(excel, sheet_name)
                except Exception as exc:
                    issues.append(Issue("error", f"ошибка чтения листа: {exc}", file=file_path.name, sheet=sheet_name))
                    continue

                processed, notes = process_sheet(sheet_df, year, month_num, day, max_columns)
                for note in notes:
                    issues.append(Issue("warning", note, file=file_path.name, sheet=sheet_name))
                if processed is None:
                    issues.append(Issue("warning", "лист пропущен", file=file_path.name, sheet=sheet_name))
                else:
                    frames.append(processed)
    except Exception as exc:
        issues.append(Issue("error", f"не удалось открыть файл: {exc}", file=file_path.name))
        return FileOutcome(path=file_path, status="skipped", month_name=month_name, month_num=month_num, issues=issues)

    if not frames:
        issues.append(Issue("warning", "нет данных для обработки", file=file_path.name))
        return FileOutcome(path=file_path, status="skipped", month_name=month_name, month_num=month_num, issues=issues)

    frame = pd.concat(frames, ignore_index=True, sort=False)
    logger.info("Файл %s обработан: %s строк", file_path.name, len(frame))
    return FileOutcome(
        path=file_path,
        status="ok",
        month_name=month_name,
        month_num=month_num,
        frame=frame,
        issues=issues,
    )


def _remove_stale_results(output_dir: Path) -> None:
    for pattern in ("Результат_*.xlsx", "ИТОГ_*.xlsx"):
        for path in output_dir.glob(pattern):
            try:
                path.unlink()
            except OSError:
                pass


def process_year(year_dir: Path, year: int, max_columns: int | None = None) -> ProcessingSummary:
    """Process every workbook in a year folder and write monthly results.

    Multiple files for the same month are merged instead of overwriting each
    other. Generated files from previous runs are removed first so stale
    months never leak into the annual report.
    """
    year_dir = Path(year_dir)
    files = list_excel_files(year_dir)
    summary = ProcessingSummary(year=year, total_source_files=len(files))
    logger.info("Обработка года %s: Excel-файлов — %s", year, len(files))

    if not files:
        summary.issues.append(Issue("error", f"в папке {year_dir} не найдено Excel-файлов"))
        return summary

    output_dir = year_dir / str(year)
    output_dir.mkdir(exist_ok=True)
    summary.output_dir = output_dir
    _remove_stale_results(output_dir)

    by_month: dict[str, list[pd.DataFrame]] = {}
    for file_path in files:
        outcome = process_file(file_path, year, max_columns)
        summary.issues.extend(outcome.issues)
        if outcome.status == "ok" and outcome.frame is not None and outcome.month_name:
            by_month.setdefault(outcome.month_name, []).append(outcome.frame)
            summary.processed_files += 1
        else:
            summary.skipped_files += 1

    for month_name in CONFIG["MONTHS"]:
        frames = by_month.get(month_name)
        if not frames:
            continue
        if len(frames) > 1:
            summary.issues.append(Issue("info", f"месяц {month_name}: объединено файлов — {len(frames)}"))
        result_df = pd.concat(frames, ignore_index=True, sort=False)
        output_file = output_dir / f"Результат_{month_name}.xlsx"
        try:
            result_df.to_excel(output_file, index=False, engine="openpyxl")
        except Exception as exc:
            summary.issues.append(Issue("error", f"не удалось сохранить {output_file.name}: {exc}"))
            continue
        summary.results[month_name] = output_file
        summary.merged_months[month_name] = len(frames)

    logger.info(
        "Год %s: обработано %s, пропущено %s, месяцев %s",
        year,
        summary.processed_files,
        summary.skipped_files,
        summary.month_count,
    )
    return summary


def build_report(result_dir: Path, year: int) -> ReportResult:
    """Merge monthly results into ``ИТОГ_<year>.xlsx``."""
    result = ReportResult()
    result_dir = Path(result_dir)
    logger.info("Сборка отчёта за %s из %s", year, result_dir)
    if not result_dir.exists():
        result.issues.append(Issue("error", f"папка с результатами не найдена: {result_dir}"))
        return result

    files = sorted(result_dir.glob("Результат_*.xlsx"))
    if not files:
        result.issues.append(Issue("error", "нет файлов Результат_*.xlsx — сначала обработайте месяцы"))
        return result

    frames: list[pd.DataFrame] = []
    for file_path in files:
        try:
            df = pd.read_excel(file_path, engine="openpyxl")
        except Exception as exc:
            result.issues.append(Issue("error", f"ошибка чтения: {exc}", file=file_path.name))
            continue
        if find_fio_column(df) is None or "Дата" not in df.columns:
            result.issues.append(Issue("warning", "пропущен: нет ФИО или даты", file=file_path.name))
            continue
        frames.append(df)
        result.files.append(file_path.name)

    if not frames:
        result.issues.append(Issue("error", "не удалось загрузить ни одного файла"))
        return result

    final_df = pd.concat(frames, ignore_index=True, sort=False)
    dates = pd.to_datetime(final_df["Дата"], format="%d.%m.%Y", errors="coerce")
    valid = dates.dropna()
    if not valid.empty:
        result.period_start = valid.min().strftime("%d.%m.%Y")
        result.period_end = valid.max().strftime("%d.%m.%Y")
        formatted = dates.dt.strftime("%d.%m.%Y")
        final_df["Дата"] = formatted.where(dates.notna(), final_df["Дата"])
        final_df = final_df.sort_values(dates.name, key=lambda s: pd.to_datetime(s, format="%d.%m.%Y", errors="coerce"))

    result.rows = len(final_df)
    result.columns = len(final_df.columns)

    output_file = result_dir / f"ИТОГ_{year}.xlsx"
    try:
        final_df.to_excel(output_file, index=False, engine="openpyxl")
    except Exception as exc:
        result.issues.append(Issue("error", f"не удалось сохранить итоговый файл: {exc}"))
        return result

    result.path = output_file
    return result


def extract_zip(data: bytes, filename: str) -> Path:
    """Extract an uploaded ZIP into a fresh temporary directory.

    Unsafe member names (absolute paths, ``..``) are skipped.
    """
    temp_dir = Path(tempfile.mkdtemp(prefix="excel_processor_"))
    zip_path = temp_dir / Path(filename).name
    zip_path.write_bytes(data)

    with zipfile.ZipFile(zip_path) as archive:
        for member in archive.infolist():
            parts = Path(member.filename).parts
            if member.filename.startswith(("/", "\\")) or ".." in parts:
                continue
            archive.extract(member, temp_dir)

    logger.info("ZIP %s распакован в %s", filename, temp_dir)
    return temp_dir


def month_order(names: Iterable[str]) -> list[str]:
    """Sort month names in calendar order."""
    return sorted(names, key=lambda name: CONFIG["MONTHS"].get(name, 99))
