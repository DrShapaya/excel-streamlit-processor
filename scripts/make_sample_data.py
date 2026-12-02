"""Generate deterministic sample data for manual and automated QA.

Creates::

    sample_data/2024/ЯНВАРЬ.xlsx
    sample_data/2024/ФЕВРАЛЬ.xlsx
    sample_data.zip

The app expects one sheet per day, named with the day number ("1", "2", ...),
and a ``ФИО`` column in every sheet.

Run from the repository root::

    python scripts/make_sample_data.py

The data is synthetic; no real personal data is used.
"""

from __future__ import annotations

import zipfile
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
SAMPLE_DIR = ROOT / "sample_data"
ZIP_PATH = ROOT / "sample_data.zip"
MONTHS = {"ЯНВАРЬ": 1, "ФЕВРАЛЬ": 2}
DAYS = 3
EMPLOYEES = [f"Тестовый Сотрудник {i}" for i in range(1, 6)]


def build_day_frame(day: int) -> pd.DataFrame:
    rows = []
    for index, employee in enumerate(EMPLOYEES, start=1):
        rows.append(
            {
                "ФИО": employee,
                "Подразделение": f"Отдел {index % 2 + 1}",
                "Сумма": day * 100 + index,
            }
        )
    return pd.DataFrame(rows)


def main() -> None:
    SAMPLE_DIR.mkdir(exist_ok=True)
    year_dir = SAMPLE_DIR / "2024"
    year_dir.mkdir(exist_ok=True)

    for month_name in MONTHS:
        path = year_dir / f"{month_name}.xlsx"
        with pd.ExcelWriter(path, engine="openpyxl") as writer:
            for day in range(1, DAYS + 1):
                build_day_frame(day).to_excel(writer, sheet_name=str(day), index=False)

    with zipfile.ZipFile(ZIP_PATH, "w", zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(year_dir.glob("*.xlsx")):
            archive.write(path, arcname=f"2024/{path.name}")

    print(f"Sample year folder: {year_dir}")
    print(f"Sample ZIP archive: {ZIP_PATH}")


if __name__ == "__main__":
    main()
