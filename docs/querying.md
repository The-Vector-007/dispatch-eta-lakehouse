# Querying the lakehouse with DuckDB

Spark owns the writes. DuckDB is the read side: in-process, no server, no JVM, and it starts
in milliseconds instead of the ~40s a `SparkSession` needs just to run a `SELECT`.

## Two entry points

```
make sql       # Python REPL, connection and views ready
make sql-ui    # browser UI at http://localhost:4213
```

Both call `get_duckdb_connection()` in `engines/duckdb/session.py`, which loads the `httpfs`
and `delta` extensions, creates the SeaweedFS secret, and registers the views.

### The UI

`make sql-ui` prints the URL and the registered views, then blocks — the UI dies with the
process, so leave the terminal open and `ctrl-c` when finished. Open `localhost:4213` in a
browser (on WSL2 that means the Windows browser; `start_ui_server()` is used rather than
`start_ui()` precisely because WSL has no browser to launch).

First load takes ~20s while the UI initialises. It runs **unauthenticated** — the "Sign in to
MotherDuck" button is optional and nothing leaves the machine. Notebooks persist in `~/.duckdb`
between sessions.

To run a query: welcome screen -> *OR GIVE ME AN EMPTY NOTEBOOK* -> *+ Add Cell* -> type SQL ->
`Ctrl+Enter`.

**Do not launch the UI with a bare `duckdb -ui`.** That instance has no `delta` extension and
no SeaweedFS secret, so every lakehouse query fails and the UI looks broken.

## Views

Every Delta table is registered as a view named `<layer>.<table>`, so queries use plain names:

```sql
SELECT * FROM silver.dim_menu_items;
```

Registration is by glob over `s3://lakehouse/*/*/_delta_log/*.json`, so a new layer appears
without a code change, and Spark's `checkpoints/` directories are skipped automatically
because they have no transaction log.

The views are lazy — each query re-reads the Delta log, so they track whatever Spark has
written rather than being a snapshot taken at registration. They are session-scoped: the
connection is in-memory, so every `make sql` / `make sql-ui` re-registers them.

## Always `delta_scan`, never `read_parquet`

Writing the S3 path directly looks equivalent and is not:

```sql
SELECT count(*) FROM delta_scan('s3://lakehouse/silver/dim_menu_items');      -- 16  correct
SELECT count(*) FROM read_parquet('s3://lakehouse/silver/dim_menu_items/*.parquet');  -- 46  WRONG
```

`read_parquet` globs the whole prefix and so includes files the transaction log has
tombstoned. `silver_dims.py` does SCD2 MERGEs, so superseded versions are on disk — a 3x
overcount that looks like plausible data. Bronze is append-only and the two agree there,
which is what makes the trap easy to miss: validating on bronze proves nothing about silver.

The views and the `scan()` helper only ever emit `delta_scan`.

Also note the Spark jobs use `s3a://` (a Hadoop scheme). DuckDB uses `s3://`.

## Starter queries

```sql
-- SCD2 history: two versions after the price change
SELECT item_id, price, is_current, effective_from, effective_to
FROM silver.dim_menu_items
WHERE item_id = 'mi_002' ORDER BY effective_from;

-- current rows only, by merchant
SELECT m.name AS merchant, count(*) AS items, round(avg(i.price), 2) AS avg_price
FROM silver.dim_menu_items i
JOIN silver.dim_merchants m USING (merchant_id)
WHERE i.is_current
GROUP BY m.name ORDER BY avg_price DESC;

-- what the quarantine layer caught
SELECT failure_reason, count(*) FROM bronze.orders_quarantine GROUP BY 1 ORDER BY 2 DESC;

-- profile any table
SUMMARIZE silver.fact_order_events;
```

## DuckDB 2.0 API notes

Relations no longer have `fetchone()`. Use `con.execute(sql).fetchone()`, and do not leave an
unconsumed `execute()` result open before calling `con.sql()` on the same connection — that
raises `ResourceInUseException`.

`.df()` needs pandas/numpy, which are not dependencies here. Use `.show()` or `.fetchall()`,
or wrap the query to select from it: `SELECT ... FROM (SUMMARIZE silver.fact_order_events)`.

## Read-only by design

The `delta` extension cannot write. Spark keeps ownership of the write path, which means no
query run here can corrupt the lakehouse.
