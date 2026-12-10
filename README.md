# mssql_clickhouse

Two-stage table migration: Microsoft SQL Server → PostgreSQL staging via ADBC, then PostgreSQL → ClickHouse via QuickHouse.

## Setup

1. Install the project dependencies with `uv sync`.
2. Copy `config/dashboard.example.yml` to `config/dashboard.yml`, replace `YOUR_TABLE_NAME`, and adjust the table groups and filters.
3. Set the connection environment variables used by the example config:

   - `MSSQL_SERVER`, `MSSQL_DATABASE`, `MSSQL_USER`, `MSSQL_PASSWORD`
   - `POSTGRES_HOST`, `POSTGRES_DATABASE`, `POSTGRES_USER`, `POSTGRES_PASSWORD`
   - `CLICKHOUSE_HOST`, `CLICKHOUSE_DATABASE`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`

4. Run the migration with `uv run .\main.py` on Windows or `uv run python main.py` on Linux/macOS.

The PostgreSQL staging tables are replaced on each run. QuickHouse uses the configured table mode for the ClickHouse load.
