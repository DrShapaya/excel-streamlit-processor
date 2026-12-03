# AGENTS.md

Инструкции для автономных агентов и разработчиков. Читать перед изменениями.

## Что это

Streamlit-приложение на Python: обрабатывает Excel-файлы с месячными данными
и собирает итоговый годовой отчёт.

- `app.py` — точка входа (описана в README).
- `app2_0.py` — совместимый alias, вызывает тот же интерфейс.
- `excel_processor/core.py` — вся обработка Excel, без Streamlit.
- `excel_processor/ui.py` — интерфейс Streamlit.
- `ExcelProcessor.exe/Excel Processor.py` — исходник Tkinter-версии; логика
  синхронизирована с `excel_processor.core`.
- `ExcelProcessor.exe/ExcelProcessor.exe` — старая сборка (Git LFS). После
  правок исходника её нужно пересобрать PyInstaller; большие бинарники не
  коммитить.

Требуется Python 3.11+ (CI использует 3.11).

## Установка и запуск

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
streamlit run app.py
```

Приложение откроется на http://localhost:8501.

## Проверки перед коммитом

```bash
ruff check .
ruff format --check .
pytest
python -m py_compile "ExcelProcessor.exe/Excel Processor.py"
```

Тесты запускаются через pytest-xdist (`-n auto`), покрытие `excel_processor.core`
проверяется порогом `--cov-fail-under=80` (см. `pyproject.toml`). Если pytest
падает из-за покрытия, добавьте тесты, а не снижайте порог. UI проверяется
вручную по QA-сценарию ниже.

Опционально включите git-хуки:

```bash
pre-commit install
pre-commit run --all-files
```

CI (`.github/workflows/ci.yml`) выполняет те же шаги на каждый push и PR.

## QA-сценарий (интерактивная проверка)

1. Сгенерировать синтетические данные (без реальных ПДн):

   ```bash
   python scripts/make_sample_data.py
   ```

   Появятся `sample_data/2024/ЯНВАРЬ.xlsx`, `sample_data/2024/ФЕВРАЛЬ.xlsx`
   и `sample_data.zip`.

2. Запустить приложение: `streamlit run app.py`.

3. Открыть http://localhost:8501 и выбрать источник:
   - **Локальная директория** → ввести абсолютный путь к `<repo>/sample_data`,
     нажать Enter;
   - либо **Загрузка ZIP-архива** → загрузить `<repo>/sample_data.zip`.

4. Выбрать год `2024` в списке.

5. Нажать **«📁 Подготовить файлы месяцев»**. В `sample_data/2024/2024/`
   появятся `Результат_ЯНВАРЬ.xlsx` и `Результат_ФЕВРАЛЬ.xlsx`.

6. Нажать **«📊 Собрать итоговый файл за год»**. Создастся `ИТОГ_2024.xlsx`,
   появится кнопка скачивания и статистика по строкам.

Ожидаемый результат: в блоке «Результаты обработки» —
«Обработано файлов: 2, пропущено: 0», итоговый файл содержит 30 строк
(3 дня × 5 сотрудников × 2 месяца). В Excel-файлах должен быть лист на каждый
день с числовым именем (`1`, `2`, `3`) и колонкой `ФИО`. Без данных приложение
показывает «Не найдено папок с годами (2000–2100)».

## Структура

```
app.py                 # точка входа Streamlit
app2_0.py              # совместимый alias
excel_processor/
  core.py              # обработка Excel, без Streamlit
  ui.py                # интерфейс Streamlit
scripts/               # генератор тестовых данных
tests/                 # тесты ядра (pytest)
conftest.py            # добавляет корень репозитория в sys.path
pyproject.toml         # ruff, pytest, coverage
requirements*.txt      # зависимости с точными версиями
.github/workflows/     # CI
```

## Поведение обработки

- Несколько файлов одного месяца объединяются; перезаписи нет.
- Перед обработкой удаляются старые `Результат_*.xlsx` и `ИТОГ_*.xlsx`
  в подпапке года.
- ZIP распаковывается один раз за сессию и не удаляется между шагами.
  «Сбросить сессию» очищает временную папку и результаты в UI.
- Заголовок ищется в первых 20 строках листа.
- Больше 50 столбцов — обрезка с предупреждением в «Замечаниях».
- `.xls` читается через `xlrd`.

## Конвенции

- Python 3.11, аннотации типов для новых функций.
- Логирование через `logger` из `excel_processor.core`; настройка — `configure_logging()`.
- Строки до 120 символов; форматирование — `ruff format`.
- Тесты: файлы `tests/test_*.py`, функции `test_*`.
- Сообщения коммитов: короткое повелительное наклонение, например
  `add monthly aggregation test`.
- Не коммитить `sample_data/`, `*.log`, `.coverage`, `reports/`, `build/`, `dist/`.

## Ограничения

- Секреты и переменные окружения не требуются.
- Данные обрабатываются локально; приложение не отправляет файлы во внешние сервисы.
- Не удалять и не переписывать `ExcelProcessor.exe/ExcelProcessor.exe`
  (указатель Git LFS).
