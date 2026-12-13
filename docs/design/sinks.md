# Object-store output (sinks)

`workload_engine.generate(plan, out_dir)` writes to a local folder or to an object store. An
object-store `out_dir` is a URL:

| Store | URL |
|---|---|
| Amazon S3 (and S3-compatible: MinIO, ...) | `s3://bucket/prefix` |
| Google Cloud Storage | `gs://bucket/prefix` |
| Azure Blob Storage / ADLS Gen2 | `az://container/prefix`, `abfs[s]://container@account.dfs.core.windows.net/prefix` |

One Rust interface (`wdg-core/src/sink.rs`, `ObjectSink`) covers all three through the
`object_store` crate. The files, their bytes and the manifest are the same as for local output
(the manifest adds `location`).

## How a run writes

1. Each chunk file is written whole to a local staging folder (a temporary folder, removed when
   the run ends), exactly as local output is written.
2. It is uploaded under its final name: one PUT up to `part_size` (default 16 MiB), a multipart
   upload above (parts of `part_size`, 4 in flight). An object appears under its name only once its
   upload completes, so an object that exists is whole. Its SHA-256 is stored in the object's
   metadata (`wdgsha256`).
3. The staged file is removed, and the chunk's journal record is written as an object
   `.progress[.shard-k-of-n]/<table>/<chunk>.json` (object stores cannot append).
4. When every chunk is uploaded, the manifest (`manifest.json`, or `manifest.shard-k-of-n.json`) is
   written; then the journal objects are deleted. **A run is complete when its manifest exists.**

Retries: every request is retried by object_store (up to 10 times, exponential backoff, 3 minutes
at most); a file whose upload still fails is uploaded again from the start, 3 attempts in all
(4 s and 16 s apart; an unfinished multipart upload is aborted).

Bandwidth: every generator thread uploads its own files, so the sink caps the upload requests in
flight across all of them: `upload_requests` (default 8; a single PUT holds one, a multipart upload
up to 4 parts). Each request has a time limit of `request_timeout` seconds (default 600; object_store's
own 30 s is too short for a 16 MiB part on a slow link). Found on a live S3 run from a laptop
uploading at about 1.1 MB/s: with 14 threads, up to 56 parts of 16 MiB were in flight, each needed
minutes, and every one hit the 30 s limit. Raise `upload_requests` on a fast link (a cloud machine
in the bucket's region), lower it on a slow one.

Error messages: object-store errors pass through one redaction step before they reach Python. It
drops URL query strings (signed URLs), blanks the error-body elements that echo the request's
credentials (S3's `AWSAccessKeyId`, `CanonicalRequest` with its `x-amz-security-token` header,
`StringToSign`, `SignatureProvided`; Azure's `AuthenticationErrorDetail`), and replaces any value of
a credential variable in the environment (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
`AWS_SESSION_TOKEN`, Azure keys and SAS tokens, ...) with `[redacted]`. Found on a live S3 run: a
wrong secret made S3 answer `SignatureDoesNotMatch` with the canonical request, and the message
carried the live session token.

An abort can fail too (the link that failed the upload may fail the abort): the incomplete upload
then stays in the bucket until removed. Set a lifecycle rule on the bucket
(`AbortIncompleteMultipartUpload` after a day) or abort them (`aws s3api list-multipart-uploads`).

## Resume and sharding

`resume=True` reads the manifest and the journal objects of the earlier run and skips every chunk
whose objects exist with the recorded size **and** the recorded SHA-256 in their metadata (a HEAD
request per object; nothing is downloaded). Anything else is written again.

Shards (`shard=(k, n)`) run in separate processes or machines against the same URL; each writes
its own journal and shard manifest, and `merge_shards(plan, url, n)` joins them into
`manifest.json`.

## Credentials

Only from the environment and each cloud's standard provider chain, as object_store reads them:

- S3: `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_SESSION_TOKEN`, `AWS_REGION`,
  `AWS_ENDPOINT` (S3-compatible stores), web identity and instance metadata. Profiles in
  `~/.aws/config` (SSO) are not read: export them first, e.g.
  `eval "$(aws configure export-credentials --format env)"`.
- GCS: `GOOGLE_SERVICE_ACCOUNT` / `GOOGLE_APPLICATION_CREDENTIALS`, application default
  credentials, instance metadata.
- Azure: `AZURE_STORAGE_ACCOUNT_NAME` with `AZURE_STORAGE_ACCOUNT_KEY`, a SAS
  (`AZURE_STORAGE_SAS_KEY`), a service principal (`AZURE_CLIENT_ID`, ...), managed identity.

Credentials are never logged, never in manifests and never in error messages: the manifest records
`location`, the URL without user info, query or fragment, and error messages have the query part
of every URL removed (where SAS tokens and presigned signatures live).

## Verification

`verify_data` reads local folders. For object-store output, copy it first:
`workload_engine.download(url, local_dir)` fetches the manifest and every file it lists (data
files, and for Iceberg and Delta output the `metadata_files`: table metadata, manifest lists and
manifests, `catalog.db`, Delta logs) and checks each file's size and SHA-256. Files are copied
unchanged, so the copy's Iceberg metadata and catalog still point at the URL; `verify_data` reads
the copy through the manifest and does not need them. To read the copy with an Iceberg reader,
call `relocate_tables(plan, local_dir)`: it writes the table metadata and catalog for the local
folder (what generating there would write) and updates its manifest; data files are not touched.
Delta logs hold relative paths and come out unchanged. A manifest with table formats but no
`metadata_files` (written before manifest format 1.10) is refused by `download`. Table metadata
can be added to output already in an object store with `add_table_metadata` (table-formats.md):
only metadata objects and `manifest.json` are written. (Reading in place through DuckDB's httpfs/azure extensions was not
chosen: the azure extension is not available offline, and emulator endpoints need per-store
settings.)

## Tests

`packages/workload-engine/tests/test_object_stores.py` runs against MinIO, fake-gcs-server and
Azurite in Docker when `WDG_TEST_OBJECT_STORES=docker`; the fixture starts its own containers on
free ports and removes them. The GCS emulator must accept XML API uploads: the
`tustvold/fake-gcs-server` fork (on arm64, build it from its `support-xml-api` branch and pass
`WDG_TEST_GCS_IMAGE`). It has no multipart uploads, so multipart is tested on S3 and Azure only.
`WDG_TEST_GCS_IMAGE=none` starts no GCS emulator; the gs:// cases skip.

Later: a REST/Glue catalog, server-side encryption options, and writing straight from memory
without staging.
