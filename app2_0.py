"""Compatibility entry point.

This file used to hold a second, divergent implementation. It now delegates to
the shared UI in ``excel_processor.ui``; use ``app.py`` for new work.
"""

from excel_processor.ui import run

if __name__ == "__main__":
    run()
