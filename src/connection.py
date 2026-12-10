from contextlib import closing
from urllib.parse import quote

import adbc_driver_manager.dbapi as adbc
import clickhouse_connect
import quickhouse as qh
from loguru import logger


# =========================================================
# SQL Server
# =========================================================

def mssql_connection(config: dict):
    logger.info("Connecting to SQL Server...")

    conn = adbc.connect(
        driver="mssql",
        uri=(
            f"Server={config['server']};"
            f"Database={config['database']};"
            f"Uid={config['user']};"
            f"Pwd={config['password']};"
            "TrustServerCertificate=true;"
            "Connection Timeout=600;"
        ),
    )

    logger.success("SQL Server connected")

    return conn


# =========================================================
# PostgreSQL staging database
# =========================================================

def postgresql_connection(config: dict):
    logger.info("Connecting to PostgreSQL...")

    username = quote(str(config["user"]), safe="")
    password = quote(str(config["password"]), safe="")
    database = quote(str(config["database"]), safe="")
    host = config["host"]
    port = config.get("port", 5432)
    uri = f"postgresql://{username}:{password}@{host}:{port}/{database}"

    conn = adbc.connect(driver="postgresql", uri=uri)
    logger.success("PostgreSQL connected")
    return conn


# =========================================================
# ClickHouse
# =========================================================

def clickhouse_connection(config: dict):
    logger.info("Connecting to ClickHouse...")

    client = clickhouse_connect.get_client(
        host=config["host"],
        port=config.get("port", 8123),
        username=config["user"],
        password=config["password"],
        database=config["database"],
        connect_timeout=config.get("connect_timeout", 30),
        send_receive_timeout=config.get("send_receive_timeout", 600),
    )

    logger.success("ClickHouse connected")

    return client


def quickhouse(config: dict):
    logger.info("Connecting to ClickHouse...")
    destination = qh.ClickHouse(
        url=f"http://{config['host']}:{config.get('port', 8123)}",
        database=config["database"],
        user=config["user"],
        password=config["password"],
    )
    logger.success("ClickHouse connected")
    return destination


# =========================================================
# clickhouse
# =========================================================

def clickhouse_adbc_connection(config: dict):
    logger.info("Connecting to ClickHouse...")

    conn = adbc.connect(
        driver="clickhouse",
       db_kwargs={
        "uri": f"http://{config['host']}:{config.get('port', 8123)}/",
        "username": config["user"],
        "password": config["password"],
    },
    )

    logger.success("ClickHouse connected")
    return conn


# =========================================================
# Test Connections
# =========================================================

def test_connections(test_mssql: dict, test_postgresql: dict, test_clickhouse: dict):
    logger.info("Testing database connections...")

    # -----------------------------------------------------
    # MSSQL
    # -----------------------------------------------------
    try:
        with closing(mssql_connection(test_mssql)) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()

        logger.success(
            f"MSSQL connection for "
            f"{test_mssql['database']} test passed"
        )

    except Exception:
        logger.exception(
            f"MSSQL connection for "
            f"{test_mssql['database']} test failed"
        )
        raise

    # -----------------------------------------------------
    # PostgreSQL staging database
    # -----------------------------------------------------
    try:
        with closing(postgresql_connection(test_postgresql)) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                if cur.fetchone()[0] != 1:
                    raise RuntimeError("PostgreSQL SELECT 1 returned unexpected result")

        logger.success(f"PostgreSQL connection for {test_postgresql['database']} test passed")
    except Exception:
        logger.exception(f"PostgreSQL connection for {test_postgresql['database']} test failed")
        raise

    # -----------------------------------------------------
    # ClickHouse
    # -----------------------------------------------------
    try:
        client = clickhouse_connection(test_clickhouse)

        result = client.query("SELECT 1")

        if result.result_rows[0][0] != 1:
            raise RuntimeError("ClickHouse SELECT 1 returned unexpected result")

        client.close()

        logger.success(
            f"ClickHouse connection for "
            f"{test_clickhouse['database']} test passed"
        )

    except Exception:
        logger.exception(
            f"ClickHouse connection for "
            f"{test_clickhouse['database']} test failed"
        )
        raise
