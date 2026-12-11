from contextlib import closing
from datetime import date, datetime, time
from decimal import Decimal

import quickhouse as qh
import pyarrow as pa
import pyarrow.compute as pc
from alive_progress import alive_bar
from loguru import logger

from src.connection import mssql_connection, postgresql_connection, quickhouse
from src.settings import (
    POSTGRES_CONNECTION,
    SOURCE_CONNECTION,
    TARGET_CONNECTION,
    FULL_REPLACE_TABLES,
    get_migration_config,
    postgres_schema,
    source_db,
    table_types,
    target_db,
)

_FULL_REPLACE_TABLE_NAMES = {name.casefold() for name in FULL_REPLACE_TABLES}


def _quoted_identifier(name: str) -> str:
    """Quote a PostgreSQL identifier, preserving mixed-case table names."""
    return '"' + name.replace('"', '""') + '"'


def mssql_query(db: str, table_name: str, where_clause: str | None = None) -> str:
    where = f"WHERE {where_clause}" if where_clause else ""
    return f"SELECT * FROM [{db}].[dbo].[{table_name}] {where}"


MSSQL_BATCH_SIZE = 50_000


def _mssql_literal(value) -> str:
    """Render a value read from SQL Server as a safe SQL Server literal."""
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float, Decimal)):
        return str(value)
    if isinstance(value, (date, datetime, time)):
        value = value.isoformat()
    if isinstance(value, str):
        return "N'" + value.replace("'", "''") + "'"
    raise TypeError(f"Unsupported MSSQL batch key value type: {type(value).__name__}")


def mssql_batch_query(
    db: str,
    table_name: str,
    key: str,
    last_value,
    where_clause: str | None = None,
) -> str:
    """Read a bounded page, advancing by a unique, non-null key."""
    predicates = [f"({where_clause})"] if where_clause else []
    if last_value is not None:
        quoted_key = f"[{key.replace(']', ']]')}]"
        predicates.append(f"{quoted_key} > {_mssql_literal(last_value)}")
    where = " WHERE " + " AND ".join(predicates) if predicates else ""
    quoted_key = f"[{key.replace(']', ']]')}]"
    return (
        f"SELECT TOP ({MSSQL_BATCH_SIZE}) * FROM [{db}].[dbo].[{table_name}]"
        f"{where} ORDER BY {quoted_key}"
    )


def postgresql_query(schema: str, table_name: str) -> str:
    return f"SELECT * FROM {_quoted_identifier(schema)}.{_quoted_identifier(table_name)}"


def clickhouse_compatible_frame(reader: pa.RecordBatchReader) -> tuple[pa.Table, list[str]]:
    """Keep out-of-range source dates intact as text for ClickHouse."""
    frame = reader.read_all()
    text_columns = []

    for index, field in enumerate(frame.schema):
        if not (
            pa.types.is_timestamp(field.type)
            or pa.types.is_date32(field.type)
            or pa.types.is_date64(field.type)
        ):
            continue

        column = frame.column(index)
        bounds = pc.min_max(column)
        outside_clickhouse_range = any(
            (value := bounds[edge].as_py()) is not None
            and not 1900 <= value.year <= 2299
            for edge in ("min", "max")
        )
        if outside_clickhouse_range:
            frame = frame.set_column(
                index,
                pa.field(field.name, pa.string(), nullable=field.nullable),
                pc.cast(column, pa.string()),
            )
            text_columns.append(field.name)

    return frame, text_columns


def postgres_compatible_reader(reader: pa.RecordBatchReader) -> tuple[pa.RecordBatchReader, list[str]]:

    time_columns = [
        field.name
        for field in reader.schema
        if pa.types.is_time32(field.type) or pa.types.is_time64(field.type)
    ]
    if not time_columns:
        return reader, []

    fields = [
        pa.field(
            field.name,
            pa.string() if pa.types.is_time32(field.type) or pa.types.is_time64(field.type) else field.type,
            nullable=field.nullable,
            metadata=field.metadata,
        )
        for field in reader.schema
    ]
    schema = pa.schema(fields, metadata=reader.schema.metadata)

    def converted_batches():
        for batch in reader:
            arrays = [
                pc.cast(batch.column(index), pa.string())
                if pa.types.is_time32(field.type) or pa.types.is_time64(field.type)
                else batch.column(index)
                for index, field in enumerate(reader.schema)
            ]
            yield pa.RecordBatch.from_arrays(arrays, schema=schema)

    return pa.RecordBatchReader.from_batches(schema, converted_batches()), time_columns


def migrate_mssql_to_postgresql(
    source_table: str,
    staging_table: str,
    where_clause: str | None,
    batch_key: str | None = None,
) -> None:
    logger.info(
        f"Stage 1/2: MSSQL {source_db}.{source_table} "
        f"→ PostgreSQL {postgres_schema}.{staging_table}"
    )

    with (
        closing(mssql_connection(SOURCE_CONNECTION)) as source_conn,
        closing(postgresql_connection(POSTGRES_CONNECTION)) as staging_conn,
    ):
        with closing(source_conn.cursor()) as source_cur, closing(staging_conn.cursor()) as staging_cur:
            with alive_bar(None, title="MSSQL → PostgreSQL", spinner="dots", enrich_print=False) as bar:
                if batch_key:
                    last_value = None
                    first_batch = True
                    batch_number = 0
                    while True:
                        source_cur.execute(
                            mssql_batch_query(
                                source_db,
                                source_table,
                                batch_key,
                                last_value,
                                where_clause,
                            )
                        )
                        reader = source_cur.fetch_record_batch()
                        reader, converted_time_columns = postgres_compatible_reader(reader)
                        if converted_time_columns and first_batch:
                            logger.warning(
                                "Converting SQL Server TIME columns to text for PostgreSQL ADBC: "
                                f"{', '.join(converted_time_columns)}"
                            )
                        frame = reader.read_all()
                        if frame.num_rows == 0:
                            if first_batch:
                                staging_cur.adbc_ingest(
                                    staging_table,
                                    frame,
                                    mode="replace",
                                    db_schema_name=postgres_schema,
                                )
                                staging_conn.commit()
                            break

                        key_index = frame.schema.get_field_index(batch_key)
                        if key_index < 0:
                            raise ValueError(
                                f"Batch key {batch_key!r} is missing from {source_table}"
                            )
                        next_value = frame.column(key_index)[-1].as_py()
                        staging_cur.adbc_ingest(
                            staging_table,
                            frame,
                            mode="replace" if first_batch else "append",
                            db_schema_name=postgres_schema,
                        )
                        staging_conn.commit()
                        first_batch = False
                        batch_number += 1
                        last_value = next_value
                        bar(frame.num_rows)
                        logger.info(
                            f"MSSQL batch {batch_number} for {source_table}: "
                            f"{frame.num_rows:,} rows; last {batch_key}={last_value}"
                        )
                else:
                    source_cur.execute(mssql_query(source_db, source_table, where_clause))
                    reader = source_cur.fetch_record_batch()
                    reader, converted_time_columns = postgres_compatible_reader(reader)
                    if converted_time_columns:
                        logger.warning(
                            "Converting SQL Server TIME columns to text for PostgreSQL ADBC: "
                            f"{', '.join(converted_time_columns)}"
                        )
                    staging_cur.adbc_ingest(
                        staging_table,
                        reader,
                        mode="replace",
                        db_schema_name=postgres_schema,
                    )
                    staging_conn.commit()
                    bar()

    logger.success(
        f"Stage 1/2 complete: {source_table} → PostgreSQL.{postgres_schema}.{staging_table}"
    )


def migrate_postgresql_to_clickhouse(
    staging_table: str,
    target_table: str,
    mode: str,
    key: list[str] | None,
) -> None:
    logger.info(
        f"Stage 2/2: PostgreSQL {postgres_schema}.{staging_table} "
        f"→ ClickHouse {target_db}.{target_table}"
    )
    destination = quickhouse(TARGET_CONNECTION)

    with closing(postgresql_connection(POSTGRES_CONNECTION)) as staging_conn:
        with closing(staging_conn.cursor()) as staging_cur:
            staging_cur.execute(postgresql_query(postgres_schema, staging_table))
            with alive_bar(None, title="PostgreSQL → ClickHouse", spinner="dots", enrich_print=False) as bar:
                reader = staging_cur.fetch_record_batch()
                frame, text_columns = clickhouse_compatible_frame(reader)
                if text_columns:
                    logger.warning(
                        "Converting out-of-range date/time columns to text to preserve their values: "
                        f"{', '.join(text_columns)}"
                    )
                sync_options = {
                    "dest_table": target_table,
                    "mode": mode,
                }
                if mode == "incremental":
                    if not key:
                        raise ValueError(
                            f"Incremental ClickHouse load for {target_table} requires a configured unique key"
                        )
                    sync_options["key"] = key

                result = qh.from_pandas(
                    frame,
                    destination,
                    **sync_options,
                )
                bar()

    logger.success(f"Stage 2/2 complete: {staging_table} → {target_table}: {result}")


def migrate_table(
    source_table: str,
    target_table: str,
    where_clause: str | None,
    mode: str,
    key: list[str] | None,
) -> None:
    migrate_mssql_to_postgresql(
        source_table=source_table,
        staging_table=target_table,
        where_clause=where_clause,
        batch_key=key[0] if key and len(key) == 1 else None,
    )
    migrate_postgresql_to_clickhouse(
        staging_table=target_table,
        target_table=target_table,
        mode=mode,
        key=key,
    )


def run_migration(
    tables: list[str],
    where_clause: str | None,
    mode: str,
    keys: dict[str, list[str]],
) -> None:
    logger.info(f"Starting two-stage migration for {len(tables)} tables")
    for index, table in enumerate(tables, start=1):
        table_mode = (
            "full" if table.casefold() in _FULL_REPLACE_TABLE_NAMES else mode
        )
        logger.info(
            f"Processing table {index}/{len(tables)}: {table} (ClickHouse mode={table_mode})"
        )
        migrate_table(table, table, where_clause, table_mode, keys.get(table))
    logger.success("All configured tables completed both migration stages")


def start_migration() -> None:
    for table_type in table_types:
        logger.info(f"Migration group: {table_type}")
        tables, where_clause, mode, keys = get_migration_config(table_type)
        run_migration(tables=tables, where_clause=where_clause, mode=mode, keys=keys)
