"""Streamlit UI for the Excel processor."""

from __future__ import annotations

import shutil
from pathlib import Path

import pandas as pd
import streamlit as st

from excel_processor import core


def _init_state() -> None:
    defaults = {
        "summary": None,
        "report": None,
        "zip_id": None,
        "zip_dir": None,
        "zip_root": None,
        "source_sig": None,
        "year_sig": None,
    }
    for key, value in defaults.items():
        if key not in st.session_state:
            st.session_state[key] = value


def _cleanup_zip() -> None:
    zip_dir = st.session_state.get("zip_dir")
    if zip_dir:
        shutil.rmtree(zip_dir, ignore_errors=True)
    st.session_state.zip_id = None
    st.session_state.zip_dir = None
    st.session_state.zip_root = None


def _reset_results() -> None:
    st.session_state.summary = None
    st.session_state.report = None


def _render_issues(issues: list[core.Issue]) -> None:
    if not issues:
        return
    errors = [issue for issue in issues if issue.level == "error"]
    warnings = [issue for issue in issues if issue.level == "warning"]
    title = f"Замечания: {len(errors)} ошибок, {len(warnings)} предупреждений"
    with st.expander(title, expanded=bool(errors)):
        rows = [
            {"Уровень": issue.level, "Файл": issue.file or "", "Лист": issue.sheet or "", "Сообщение": issue.message}
            for issue in issues
        ]
        st.dataframe(pd.DataFrame(rows), width="stretch", hide_index=True)


def _render_summary(summary: core.ProcessingSummary) -> None:
    st.subheader(f"Результаты обработки за {summary.year}")
    col1, col2, col3 = st.columns(3)
    col1.metric("Обработано файлов", summary.processed_files)
    col2.metric("Пропущено файлов", summary.skipped_files)
    col3.metric("Месяцев в отчёте", summary.month_count)

    if summary.processed_files == 0:
        st.error("Не удалось обработать ни одного файла. Проверьте замечания ниже.")
    elif summary.skipped_files:
        st.warning(f"Часть файлов пропущена: {summary.skipped_files}. Причины — в замечаниях.")
    else:
        st.success(f"Обработано файлов: {summary.processed_files}, пропущено: 0.")

    if summary.results:
        st.write("**Созданные файлы:**")
        for month in core.month_order(summary.results):
            path = summary.results[month]
            merged = summary.merged_months.get(month, 1)
            suffix = f" (объединено файлов: {merged})" if merged > 1 else ""
            st.write(f"- {month}: `{path.name}`{suffix}")

    _render_issues(summary.issues)


def _render_report(report: core.ReportResult) -> None:
    title = report.path.stem if report.path else "Итоговый отчёт"
    st.subheader(title)
    if report.path is None:
        st.error("Итоговый файл не создан.")
        _render_issues(report.issues)
        return

    col1, col2, col3 = st.columns(3)
    col1.metric("Строк", f"{report.rows:,}")
    col2.metric("Столбцов", report.columns)
    period = "—"
    if report.period_start and report.period_end:
        period = f"{report.period_start} — {report.period_end}"
    col3.metric("Период", period)

    st.download_button(
        label="📥 Скачать итоговый файл",
        data=report.path.read_bytes(),
        file_name=report.path.name,
        mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        type="primary",
        width="stretch",
    )
    _render_issues(report.issues)


def _source_panel() -> tuple[Path | None, str]:
    """Render the source selector and return (data root, mode)."""
    mode = st.radio(
        "Выберите способ загрузки данных",
        ["🖥 Локальная директория", "☁️ Загрузка ZIP-архива"],
        key="mode",
    )

    if mode.startswith("🖥"):
        path_input = st.text_input(
            "Путь к директории с годами",
            key="base_path",
            placeholder=r"Например: C:\Профотбор\Реестр",
            help="Директория должна содержать папки с годами: 2024, 2025, ...",
        )
        if not path_input.strip():
            st.info("Укажите путь к директории с папками годов.")
            return None, mode
        try:
            return core.validate_directory(path_input), mode
        except core.DataValidationError as exc:
            st.error(str(exc))
            return None, mode

    uploaded = st.file_uploader(
        "Загрузите ZIP-архив с папками годов (например 2024/)",
        type=["zip"],
        key="zip_upload",
    )
    if uploaded is None:
        st.info("Загрузите ZIP-архив для продолжения.")
        return None, mode

    identity = getattr(uploaded, "file_id", None) or f"{uploaded.name}:{uploaded.size}"
    if st.session_state.zip_id != identity:
        _cleanup_zip()
        try:
            temp_dir = core.extract_zip(uploaded.getvalue(), uploaded.name)
        except Exception as exc:
            st.error(f"Не удалось распаковать архив: {exc}")
            return None, mode
        st.session_state.zip_id = identity
        st.session_state.zip_dir = str(temp_dir)
        st.session_state.zip_root = str(core.resolve_data_root(temp_dir))
        _reset_results()

    root = Path(st.session_state.zip_root) if st.session_state.zip_root else None
    if root is not None:
        st.success(f"Архив распакован: `{uploaded.name}`")
    return root, mode


def run() -> None:
    """Render the whole application."""
    core.configure_logging()
    st.set_page_config(
        page_title="📊 Обработка Excel-файлов (Месяцы → Год)",
        page_icon="📊",
        layout="wide",
        initial_sidebar_state="expanded",
    )
    _init_state()

    with st.sidebar:
        st.header("⚙️ Настройки")
        if st.button("♻️ Сбросить сессию", width="stretch"):
            _cleanup_zip()
            _reset_results()
            st.rerun()
        st.markdown("---")
        with st.expander("ℹ️ О приложении"):
            st.markdown(
                """
                **Excel Processor**

                - Обработка месячных Excel-файлов
                - Объединение данных по дням
                - Годовой отчёт

                **Формат файлов**
                - В имени файла должен быть месяц
                - Листы названы числами (дни месяца)
                - Поддерживаются `.xlsx` и `.xls`
                """
            )
        with st.expander("🆘 Помощь"):
            st.markdown(
                """
                Если файл не обработан:

                1. В названии файла есть месяц (`Январь`, `за января`, ...)
                2. Есть лист с номером дня (`1`, `2`, ...)
                3. В листе есть колонка `ФИО`
                4. Заголовки не выше 20-й строки
                """
            )

    st.title("📊 Обработка Excel-файлов (Месяцы → Год)")

    st.header("1. Источник данных")
    base_dir, mode = _source_panel()
    if base_dir is None:
        return

    st.header("2. Выбор года")
    try:
        years = core.find_year_folders(base_dir)
    except OSError as exc:
        st.error(f"Не удалось прочитать директорию: {exc}")
        return
    if not years:
        st.error("Не найдено папок с годами (2000–2100). Проверьте структуру директории.")
        return

    year = st.selectbox("Год для обработки", years, index=0)
    year_dir = base_dir / year
    if not year_dir.exists():
        st.error(f"Папка года не найдена: {year_dir}")
        return

    source_sig = f"{mode}|{base_dir}"
    if st.session_state.source_sig != source_sig:
        st.session_state.source_sig = source_sig
        _reset_results()
    if st.session_state.year_sig != f"{source_sig}|{year}":
        st.session_state.year_sig = f"{source_sig}|{year}"
        _reset_results()

    st.header("3. Обработка")
    files = core.list_excel_files(year_dir)
    if files:
        st.write(f"**Найдено Excel-файлов:** {len(files)}")
        rows = []
        unknown_month = False
        for path in files:
            month = core.extract_month(path.name)
            if month is None:
                unknown_month = True
            rows.append(
                {
                    "Файл": path.name,
                    "Месяц": month[0] if month else "не определён",
                    "Размер, KB": round(path.stat().st_size / 1024, 1),
                }
            )
        st.dataframe(pd.DataFrame(rows), width="stretch", hide_index=True)
        if unknown_month:
            st.warning("У части файлов месяц не определяется — они будут пропущены.")
    else:
        st.warning("В папке года не найдено Excel-файлов.")

    col1, col2 = st.columns(2)
    with col1:
        process_clicked = st.button(
            "📁 Подготовить файлы месяцев",
            type="primary",
            width="stretch",
            disabled=not files,
        )
    with col2:
        report_clicked = st.button(
            "📊 Собрать итоговый файл за год",
            type="secondary",
            width="stretch",
        )

    if process_clicked:
        try:
            summary = core.process_year(year_dir, int(year), core.CONFIG["MAX_COLUMNS"])
        except Exception as exc:  # pragma: no cover - defensive UI guard
            st.error(f"Ошибка обработки: {exc}")
        else:
            st.session_state.summary = summary
            st.session_state.report = None
            st.rerun()

    if report_clicked:
        try:
            report = core.build_report(year_dir / year, int(year))
        except Exception as exc:  # pragma: no cover - defensive UI guard
            st.error(f"Ошибка сборки отчёта: {exc}")
        else:
            st.session_state.report = report
            st.rerun()

    st.markdown("---")
    summary = st.session_state.summary
    if summary is not None and summary.year == int(year):
        _render_summary(summary)

    report = st.session_state.report
    if report is not None:
        _render_report(report)

    with st.expander("🔍 Отладочная информация"):
        st.json(
            {
                "mode": mode,
                "data_root": str(base_dir),
                "year_dir": str(year_dir),
                "source_files": len(files),
                "zip_dir": st.session_state.zip_dir,
                "has_summary": summary is not None,
                "has_report": report is not None and report.path is not None,
            }
        )
