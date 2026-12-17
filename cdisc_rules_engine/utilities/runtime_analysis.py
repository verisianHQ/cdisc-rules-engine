"""
Per-rule execution times for a validation run (core.py validate -ra), and the CSV they're written to.
The CSV has one row per rule: its CORE ID and the time the rule took to execute, in milliseconds.
It's written next to the report, as <report>.runtime.csv; `core.py compare-runtime-analysis` compares two of them.
"""

import csv
from pathlib import Path
from typing import Dict

CORE_ID_COLUMN = "core_id"
RUNTIME_COLUMN = "runtime_ms"


def write_runtime_analysis(path: str, runtimes: Dict[str, float]):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([CORE_ID_COLUMN, RUNTIME_COLUMN])
        for core_id, runtime_ms in runtimes.items():
            writer.writerow([core_id, f"{runtime_ms:.3f}"])


def read_runtime_analysis(path: str) -> Dict[str, float]:
    with open(path, newline="", encoding="utf-8") as f:
        return {row[CORE_ID_COLUMN]: float(row[RUNTIME_COLUMN]) for row in csv.DictReader(f)}
