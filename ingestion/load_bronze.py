"""Copy the Iceberg bronze table into DuckDB so dbt can transform it."""
import duckdb

from bronze_writer import TABLE, get_catalog

bronze = get_catalog().load_table(TABLE).scan().to_arrow()

con = duckdb.connect("wikipulse.duckdb")
con.execute("CREATE SCHEMA IF NOT EXISTS bronze")
con.register("incoming", bronze)
con.execute("CREATE OR REPLACE TABLE bronze.wiki_events AS SELECT * FROM incoming")
rows = con.execute("SELECT count(*) FROM bronze.wiki_events").fetchone()[0]
con.close()

print(f"Loaded {rows} rows into wikipulse.duckdb")
