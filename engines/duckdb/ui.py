"""Start the DuckDB browser UI wired up to the SeaweedFS lakehouse.

Run via `make sql-ui`, then open http://localhost:4213 in a browser.

The UI attaches to the DuckDB instance it is started from, so it has to be launched
from a configured connection - a bare `duckdb -ui` has no delta extension and no
SeaweedFS secret, and every delta_scan against the lakehouse fails.
"""

import os
import signal

from engines.duckdb.session import get_duckdb_connection, table_uri

PORT = os.getenv("DUCKDB_UI_PORT", "4213")


def main() -> int:
    # get_duckdb_connection registers the views, which is what populates the UI's
    # object explorer - without them the sidebar shows an empty memory database.
    con = get_duckdb_connection()
    con.execute("INSTALL ui; LOAD ui;")
    con.execute(f"SET ui_local_port = {PORT};")
    # start_ui_server, not start_ui: start_ui opens a browser in WSL, which has none.
    # The server is reachable from the Windows browser over WSL2 localhost forwarding.
    con.execute("CALL start_ui_server();")

    tables = con.execute(
        """SELECT table_schema || '.' || table_name FROM information_schema.tables
           WHERE table_type = 'VIEW' ORDER BY 1"""
    ).fetchall()

    print(f"DuckDB UI:  http://localhost:{PORT}", flush=True)
    print(f"lakehouse:  {table_uri('')}", flush=True)
    print(f"\n{len(tables)} views registered:", flush=True)
    for (t,) in tables:
        print(f"  {t}", flush=True)
    print("\ntry:  SELECT * FROM silver.dim_menu_items;", flush=True)
    print("\nctrl-c to stop", flush=True)

    # The UI dies with this process, so block until interrupted.
    signal.pause()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
