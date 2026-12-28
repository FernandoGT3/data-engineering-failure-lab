"""Repository locations. The lab runs from a source checkout, not from an installed wheel."""

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
DBT_PROJECT_DIR = REPO_ROOT / "dbt_project"
FIXTURES_DIR = REPO_ROOT / "fixtures"
DEFAULT_ARTIFACTS_DIR = REPO_ROOT / "artifacts"
DEFAULT_REPORTS_DIR = REPO_ROOT / "reports"
