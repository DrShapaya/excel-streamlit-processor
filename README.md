# Excel Streamlit Processor

Streamlit-приложение для:
- обработки Excel-файлов по месяцам
- объединения данных в итоговый файл за год

## Запуск локально

Требуется Python 3.11+.

```bash
# Установить зависимости (версии зафиксированы)
pip install -r requirements.txt

# Запустить сервер
streamlit run app.py
```

Приложение откроется на http://localhost:8501.

## Разработка

```bash
# Зависимости для тестов и линтера
pip install -r requirements-dev.txt

# Проверки
ruff check .
ruff format --check .
pytest
```

Тесты запускаются с покрытием (`--cov-fail-under=10`, см. `pyproject.toml`).
Git-хуки (ruff + pytest) включаются командой `pre-commit install`.

Тестовые данные для ручной проверки:

```bash
python scripts/make_sample_data.py
```

Подробный сценарий проверки и конвенции — в [AGENTS.md](AGENTS.md).

## Структура

- `app.py` — интерфейс Streamlit (описан в README)
- `app2_0.py` — версия 2.0 с логированием и валидацией
- `tests/` — unit-тесты
- `scripts/` — генератор тестовых данных
- `.github/workflows/ci.yml` — линтер, форматирование и тесты в CI
