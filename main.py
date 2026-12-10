from loguru import logger


def main():
    from loguru import logger

from src.pipeline_adbc_quickhouse import start_migration
from src.settings import POSTGRES_CONNECTION, SOURCE_CONNECTION, TARGET_CONNECTION, source_db, target_db
from src.connection import test_connections



def main():
    logger.info("=" * 80)
    logger.info("Checking MSSQL, PostgreSQL staging, and ClickHouse connections")
    test_connections(SOURCE_CONNECTION, POSTGRES_CONNECTION, TARGET_CONNECTION)
    logger.info("=" * 80)
    logger.opt(colors=True).info(
        f"Two-stage data migration started from MSSQL {source_db} through PostgreSQL "
        f"{POSTGRES_CONNECTION['database']} to ClickHouse {target_db}"
    )
    start_migration()
    logger.info("=" * 80)

if __name__ == "__main__":
    main()
