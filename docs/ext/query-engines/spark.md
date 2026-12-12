# Spark

**Draft: checked against Apache Spark 4.3.0 in Docker (Spark Thrift Server with its built-in Hive
metastore, and the Spark History Server), not yet against EMR, Dataproc or a cluster with an
external Hive metastore.** The queries are written for Spark 3.4 or later.

This page is for self-managed Spark SQL: Spark with a Hive metastore or Spark's built-in catalog,
on EMR, Dataproc or your own cluster. For Databricks, see [Databricks](databricks.md).

## What we collect

| Item | Needed for | Source in Spark |
|---|---|---|
| Tables and views | Always | `SHOW TABLES IN <database>` and `SHOW VIEWS IN <database>` |
| Columns | Always | `DESCRIBE TABLE <table>`, one statement per table or view |
| CREATE statements | Always | `SHOW CREATE TABLE <table>`, one statement per table or view |
| Query history | Result/scan row fidelity | The Spark History Server REST API: the SQL text, status, start time and duration of the queries your Spark applications ran, from the last 30 days unless you give a time window |
| Statistics (optional, off by default) | Closer column distributions | Computed with aggregate queries: row counts, null counts, approximate distinct counts, lengths; min/max, top values and quantiles only if you agree to share values |

No table rows are read or exported. The statistics queries, if you enable them, return only
aggregates.

Spark has no `information_schema`, so tables and columns are listed with the commands above.
Only these exact commands run, with every name quoted: `SHOW TABLES IN`, `SHOW VIEWS IN`,
`DESCRIBE TABLE` and `SHOW CREATE TABLE`.

Temporary views are left out. Spark does not keep `NOT NULL` in the metastore, so every column
is extracted as nullable.

## Prerequisites

- A way to run Spark SQL against your metastore: `spark-submit` or `pyspark` on the cluster, a
  notebook, or the Spark Thrift Server.
- Read access to the metastore for the databases you extract. For statistics, also read access to
  the tables' files (the same access a `SELECT` needs).
- For query history:
  - Event logging on for the applications whose queries you want (`spark.eventLog.enabled=true`,
    with `spark.eventLog.dir` pointing where your History Server reads). EMR and Dataproc turn it on
    by default.
  - A Spark History Server we can read over HTTP, for example `http://history-host:18080`. The
    History Server keeps applications only as long as its cleaner settings allow
    (`spark.history.fs.cleaner.maxAge`, 7 days by default).

What the History Server records as a query's text depends on how the query was sent:

| Client | Recorded text | Extracted |
|---|---|---|
| Spark Thrift Server (JDBC/ODBC clients, `beeline`, BI tools) | The SQL statement | Yes |
| `spark-sql` command line | The SQL statement | Yes |
| PySpark or Scala `spark.sql("...")`, DataFrame jobs | The calling line, such as `collect at etl.py:12` | No |

For jobs that call `spark.sql()`, set the statement as the job description before running it, and
it is extracted like the others:

```python
spark.sparkContext.setJobDescription(query)
spark.sql(query).collect()
```

Only queries are extracted (statements starting with `SELECT`, `WITH`, `FROM`, `VALUES`, `TABLE`
or a parenthesis), not `INSERT`, DDL or commands. The History Server does not record the session's
current database, so those fields are empty.

Names: Spark databases are the schemas here. The Hive metastore stores database and table names in
lower case and Spark compares them ignoring case, so you can write names in any case, and name
patterns (such as `fct_*`) match in any case. Give databases as `my_database` or
`spark_catalog.my_database`, and tables as `my_database.my_table` or
`spark_catalog.my_database.my_table`. The catalog name is recorded only when you write it. A whole catalog (`spark_catalog.*`) is not supported: list
the databases with `SHOW DATABASES` and name the ones you want.

## Extract with the generated script

We send you a PySpark script. It runs each statement with `spark.sql(...)` and writes the results
under a folder named `bundle`. Run it with `spark-submit extract_spark.py`, or paste it into a
`pyspark` shell or a notebook cell. It needs only Python and PySpark.

Set `HISTORY_URL` near the top of the script to your History Server (for example
`"http://history-host:18080"`) to include query history; leave it empty to skip history.

Because Spark lists columns one table at a time, the extraction takes rounds:

1. The first script lists the tables and fetches the query history. Send us the `bundle` folder.
2. The second script, made for your tables, extracts the columns and CREATE statements (and the
   table row counts, if you asked for statistics). Run it with the same `bundle` folder and send it
   back.
3. With statistics only: a third script computes the column statistics.

The first script for the database `my_database` looks like this:

<!-- generated:script -->
```python
# workload-extractor: Spark extraction script (PySpark)
# Run it where Spark SQL reaches your metastore: spark-submit <this file>, or paste it into pyspark.
# It reads metadata (and, for statistics, aggregates only) and writes the files under OUT.
# request: {"exclude": [], "history_window": null, "include": [], "schemas": ["my_database"], "stats": false, "stats_columns_exclude": [], "stats_columns_include": [], "stats_sample_percent": null, "stats_values": false, "tables": []}

import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession

OUT = 'bundle'
HISTORY_URL = ""  # your Spark History Server, for example "http://history-host:18080"; empty: no query history

spark = SparkSession.builder.getOrCreate()


def _write(name, lines):
    path = os.path.join(OUT, name)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.writelines(lines)


def _csv(values):
    return ",".join("" if v is None else '"' + v.replace('"', '""') + '"' for v in values) + "\n"


def _run(sql, name, write):
    try:
        write(spark.sql(sql))
    except Exception as e:  # keep going: a missing file is reported when the bundle is finalized
        print("failed:", name, "-", str(e).splitlines()[0] if str(e) else type(e).__name__)


def save_query(sql, name):
    """A query's full result as a step file: CSV with a header row, or JSON Lines."""

    def write(df):
        cols = df.columns
        rows = [[None if v is None else str(v) for v in r] for r in df.collect()]
        if name.endswith(".csv"):
            _write(name, [_csv(cols)] + [_csv(r) for r in rows])
        else:
            dump = [json.dumps(dict(zip(cols, r)), ensure_ascii=False, separators=(",", ":")) + "\n" for r in rows]
            _write(name, dump)

    _run(sql, name, write)


def save_rows(sql, name):
    """A command's result rows as JSON Lines, one object per row (keys: the result's column names)."""

    def write(df):
        _write(name, [json.dumps(r.asDict(), ensure_ascii=False, default=str) + "\n" for r in df.collect()])

    _run(sql, name, write)


def save_text(sql, name):
    """The first cell of a command's result as text."""

    def write(df):
        first = df.collect()
        if first and first[0][0] is not None:
            _write(name, [str(first[0][0])])

    _run(sql, name, write)


def _get(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"Accept": "application/json"}), timeout=60) as r:
        return json.loads(r.read().decode("utf-8"))


def _when(text):
    return datetime.strptime(text[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc) if text else None


def fetch_history(start, end):
    """Save the History Server's application list, and the SQL executions of every application
    attempt that ran in [start, end) (default: the last 30 days), under OUT/query_history/."""
    if not HISTORY_URL:
        print("HISTORY_URL is empty: query history skipped")
        return
    api = HISTORY_URL.rstrip("/") + "/api/v1"
    # a little wider than the window: finalize keeps exactly the executions in it
    now = datetime.now(timezone.utc)
    lo = (_when(start) or now - timedelta(days=30)) - timedelta(days=1)
    hi = (_when(end) or now) + timedelta(days=1)
    apps = _get(api + "/applications")
    _write("query_history/applications.json", [json.dumps(apps)])
    for app in apps:
        for att in app.get("attempts") or [{}]:
            began, ended = _when(att.get("startTime")), _when(att.get("endTime"))
            if (began and began >= hi) or (att.get("completed") and ended and ended < lo):
                continue
            ids = [app["id"]] + ([att["attemptId"]] if att.get("attemptId") else [])
            if not all(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.\-]*", i) for i in ids):
                raise ValueError("unexpected application id: %r" % (ids,))
            path = "/".join(urllib.parse.quote(p, safe="") for p in ids)
            execs = []
            while True:
                url = api + "/applications/" + path + "/sql?details=false&planDescription=false"
                try:
                    page = _get(url + "&offset=%d&length=500" % len(execs))
                except urllib.error.HTTPError as e:
                    if e.code != 404:
                        raise
                    page = []
                execs += page
                if len(page) < 500:
                    break
            name = ids[0] + ("_attempt" + ids[1] if len(ids) > 1 else "")
            _write("query_history/" + name + ".json", [json.dumps(execs)])

# step context
save_query(r"""SELECT
    date_format(to_utc_timestamp(current_timestamp(), current_timezone()), 'yyyy-MM-dd\'T\'HH:mm:ss.SSS\'Z\'') AS `server_time`,
    CAST(version() AS STRING) AS `engine_version`,
    CAST(current_user() AS STRING) AS `current_user`,
    CAST(NULL AS STRING) AS `current_role`,
    CAST(current_catalog() AS STRING) AS `current_catalog`,
    CAST(current_database() AS STRING) AS `current_schema`""", 'context.json')

# step list_tables: one statement per database, each result saved in its own file
save_rows(r"""SHOW TABLES IN `my_database`""", 'tables/0001.jsonl')
save_rows(r"""SHOW VIEWS IN `my_database`""", 'tables/0002.jsonl')

# step list_columns: in the next script, made from the tables and columns this one finds

# step ddl: in the next script, made from the tables and columns this one finds

# step query_history: from the Spark History Server (set HISTORY_URL above)
fetch_history(None, None)

# step table_stats: skipped: statistics are off (stats=True enables them)

# step column_stats: skipped: statistics are off (stats=True enables them)

print("done: files are in", OUT)
```
<!-- /generated:script -->

## Query history by hand

If you cannot run the script, fetch the history with `curl` (or a browser) and save the responses
in `bundle/query_history/`:

```sh
HS=http://history-host:18080
mkdir -p bundle/query_history
curl -sf "$HS/api/v1/applications" -o bundle/query_history/applications.json
```

Then, for each application in `applications.json` that ran in the period you want (default: the
last 30 days), save its SQL executions. For an application without an `attemptId`:

```sh
curl -sf "$HS/api/v1/applications/<app-id>/sql?details=false&planDescription=false&length=100000" \
  -o bundle/query_history/<app-id>.json
```

For an application with attempts (YARN), once per attempt:

```sh
curl -sf "$HS/api/v1/applications/<app-id>/<attempt-id>/sql?details=false&planDescription=false&length=100000" \
  -o bundle/query_history/<app-id>_attempt<attempt-id>.json
```

We keep only the queries submitted in the time window. The Thrift Server is one long-running
application: its file holds every query it ran.

## Statistics (optional)

Statistics queries name your exact tables and columns, so they come in the second and third
scripts, made from your table and column lists. Tell us whether values (min/max, top values,
quantiles) may be included.

- Row counts use `count(*)` on each table, never sampled.
- Column statistics are computed in one pass per table: null counts, approximate distinct counts
  (`approx_count_distinct`), and for text and binary columns the average and maximum length in
  bytes.
- With values allowed: min and max, the 20 most frequent values, and quantiles. Quantiles are
  approximate (`approx_percentile`), for numbers, dates and timestamps. `TIMESTAMP` values are
  shown in UTC.
- Columns of type `ARRAY`, `MAP` and `STRUCT` get only null counts.
- Only tables are read, not views.
- You can ask for column statistics on a sample (`TABLESAMPLE (p PERCENT) REPEATABLE (42)`: the
  same sample on every run) and leave out columns by name.
- Statistics from `ANALYZE TABLE` are not used.

## Other ways to extract

- **By hand**: run the commands from the table above for each database and table, and send us the
  results. We prefer the script: it saves each result in the format we read.
- **Connection**: run the extraction yourself with the `workload-extractor` Python package, so
  nothing leaves your side until you send the bundle. It does all rounds in one go.

  In a `pyspark` shell, notebook or `spark-submit` job, pass the Spark session
  (`pip install workload-extractor`):

  ```python
  from workload_extractor import extract

  extract.run(
      "spark",
      connection=spark,
      schemas=["my_database"],
      engine_options={"history_url": "http://history-host:18080"},
      out_dir="bundle/",
  )
  ```

  Or through the Spark Thrift Server, with PyHive
  (`pip install workload-extractor "pyhive[hive_pure_sasl]"`):

  ```python
  from workload_extractor import extract

  extract.run(
      "spark",
      url="spark://reader@thrift-host:10000",
      schemas=["my_database"],
      engine_options={"history_url": "http://history-host:18080"},
      out_dir="bundle/",
  )
  ```

  With a password (LDAP), set it in the `SPARK_THRIFT_PASSWORD` environment variable; the URL must
  not contain it. For Kerberos or other logins, make the connection with PyHive yourself and pass
  it as `connection=`:

  ```python
  from pyhive import hive
  from workload_extractor import extract

  connection = hive.connect(host="thrift-host", port=10000, auth="KERBEROS", kerberos_service_name="hive")
  extract.run("spark", connection=connection, schemas=["my_database"], out_dir="bundle/")
  ```

  The bundle records only the Thrift Server's host and port. Without `history_url` the query
  history is skipped. The History Server is read without a login; if yours needs one, fetch the
  history by hand as above.

## What to send us

The whole `bundle/` folder.
