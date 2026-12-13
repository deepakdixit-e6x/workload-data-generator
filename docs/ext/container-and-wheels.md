# Installing the test build: container image or wheels

**Draft: test build 0.1.0rc1.** Not on PyPI. Everything is a Python API: you write a short Python
script and run it; there is no command-line tool.

## Container image

The image has Python 3.12 and all four packages installed (`workload-models`,
`workload-extractor` without engine drivers, `workload-planner` with verification, and
`workload-engine`). It runs on Linux x86_64 and arm64; Docker picks the right one.

The image is private. Log in to the GitHub container registry first, with a GitHub token that can
read packages:

```sh
gh auth token | docker login ghcr.io -u <your-github-user> --password-stdin
docker pull ghcr.io/deepakdixit-e6x/workload-data-generator:0.1.0rc1
```

Run your script from the current folder. Output written under `/work` lands in that folder:

```sh
docker run --rm -v "$PWD:/work" ghcr.io/deepakdixit-e6x/workload-data-generator:0.1.0rc1 python my_run.py
```

To write to S3, pass your credentials as environment variables when you run the container. They
are never stored in the image:

```sh
docker run --rm -v "$PWD:/work" \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN -e AWS_REGION \
  ghcr.io/deepakdixit-e6x/workload-data-generator:0.1.0rc1 python my_run.py
```

The container runs as a user with id 10001. If it cannot write to the mounted folder, add
`--user "$(id -u):$(id -g)"`.

## Wheels from the GitHub pre-release

Download the wheels and install them with pip (Python 3.12 or later). The engine wheel exists for
macOS (Apple silicon and Intel) and Linux (x86_64 and aarch64, glibc 2.28 or later):

```sh
gh release download v0.1.0rc1 --repo deepakdixit-e6x/workload-data-generator -D wheels
python -m venv .venv && . .venv/bin/activate
pip install --find-links wheels \
  "workload-models==0.1.0rc1" "workload-extractor==0.1.0rc1" \
  "workload-planner[verify]==0.1.0rc1" "workload-engine==0.1.0rc1"
```

Pin the exact versions as shown: they are pre-releases, and plain `pip install workload-engine`
would not pick them. The other dependencies (pydantic, sqlglot, jinja2, DuckDB) come from PyPI.
Check the downloads against `SHA256SUMS` from the same release if you want: `shasum -a 256 -c
SHA256SUMS` inside `wheels/`.

## A first script

```python
from workload_planner import Workload, plan, verify_data
from workload_engine import generate, add_table_metadata

w = Workload.from_sql("duckdb", ddl=["schema.sql"], queries=["queries.sql"])
p = plan(w, seed=42, size="1GB")
generate(p, "out", format="parquet")          # or "s3://bucket/prefix"
add_table_metadata(p, "out", "iceberg")       # optional: Iceberg metadata over the same files
print(verify_data(p, w, "out").ok)            # the queries return rows on the generated data
```
