
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_DIR = PROJECT_ROOT / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
PROCESSED_DATA_DIR = DATA_DIR / "processed"
SAMPLE_DATA_DIR = DATA_DIR / "sample"
DOCUMENTATION_DATA_DIR = DATA_DIR / "documentation"

NOTEBOOKS_DIR = PROJECT_ROOT / "notebooks"
REPORTS_DIR = PROJECT_ROOT / "reports"
FIGURES_DIR = REPORTS_DIR / "figures"
TABLES_DIR = REPORTS_DIR / "tables"
EVIDENCE_DIR = REPORTS_DIR / "evidence"

DOCS_DIR = PROJECT_ROOT / "docs"
LOGS_DIR = PROJECT_ROOT / "logs"

for directory in [
    PROCESSED_DATA_DIR,
    SAMPLE_DATA_DIR,
    FIGURES_DIR,
    TABLES_DIR,
    EVIDENCE_DIR,
    LOGS_DIR,
]:
    directory.mkdir(parents=True, exist_ok=True)
