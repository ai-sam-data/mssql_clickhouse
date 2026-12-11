import os
import re
from pathlib import Path

import yaml


PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIG_FILE = PROJECT_ROOT / "config" / "dashboard.yml"
if not CONFIG_FILE.exists():
    CONFIG_FILE = PROJECT_ROOT / "config" / "dashboard.example.yml"


def _expand_environment(value):
    if isinstance(value, dict):
        return {key: _expand_environment(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_expand_environment(item) for item in value]
    if isinstance(value, str):
        def replace(match):
            name = match.group(1)
            if name not in os.environ:
                raise RuntimeError(f"Required environment variable {name} is not set")
            return os.environ[name]

        return re.sub(r"\$\{([A-Z0-9_]+)\}", replace, value)
    return value


with CONFIG_FILE.open("r", encoding="utf-8") as file:
    CONFIG = _expand_environment(yaml.safe_load(file))


# =========================================================
# Database
# =========================================================

SOURCE_CONNECTION = CONFIG["databases"]["source"]
POSTGRES_CONNECTION = CONFIG["databases"]["postgresql"]
TARGET_CONNECTION = CONFIG["databases"]["target"]

# =========================================================
# Configuration
# =========================================================

target_db=TARGET_CONNECTION['database']
source_db=SOURCE_CONNECTION['database']
postgres_schema=POSTGRES_CONNECTION.get("schema", "public")

qh_mode=CONFIG["quickhouse"]
# =========================================================
# Migration
# =========================================================

table_types=CONFIG["table_types"]

DEFAULT_INCREMENTAL_KEYS = {
    "T_StoreCoverage": ["MID"],
    "Mapping_JourneyPlan": ["Id"],
    "T_StockSingleKPI": ["Id"],
    "T_ShareOfShelfChild": ["Id"],
    "T_ShareOfShelfHeader": ["SOSId"],
    "Mapping_StoreShareOfShelfTarget": ["Id"],
}

FULL_REPLACE_TABLES = {"T_Visibility"}


def get_migration_config(table_type: str):
    migration_config = CONFIG[table_type]

    tables = migration_config["tables"]
    where = migration_config["where_clause"]
    mode = "full" if table_type.casefold() == "master" else "incremental"
    keys = DEFAULT_INCREMENTAL_KEYS | migration_config.get("keys", {})

    return tables, where, mode, keys
