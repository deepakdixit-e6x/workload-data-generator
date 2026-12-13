# Using the generated tables in your own catalog

**Draft: checked with Spark 4.1 (Iceberg 1.12 runtime, Iceberg tables), Trino 484 (Iceberg tables in
a REST catalog, Delta tables in a file metastore) and Iceberg REST requests (Iceberg's REST catalog
fixture 1.10). Snowflake, Databricks and AWS Glue are not yet checked against a live service; Spark
Delta statements were not run.**

When we generate your data as Iceberg or Delta tables, you can query them from the engines you
already use. You do not need a new catalog: you register each table in your existing one. We give
you the SQL statements for that; you review them and run them yourself.

What the statements do:

- Create the schema (namespace) for each group of tables, if it does not exist yet.
- Register each table from the files we generated. No data is copied or changed.

Register the tables at the place they were generated (for example the S3 folder we wrote to).
Iceberg table files record their own full location, so tables moved somewhere else must be
generated again there.

## Spark (Iceberg catalog, for example Glue, Hive, REST or JDBC)

```sql
CREATE NAMESPACE IF NOT EXISTS `lake`.`sales`;
CALL `lake`.system.register_table(table => '`sales`.`orders`', metadata_file => 's3://bucket/wh/sales/orders/metadata/v1.metadata.json');
```

`lake` is the name of your Iceberg catalog in Spark. Spark needs the Iceberg SQL extensions
(`spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions`).

## Trino (Iceberg connector)

```sql
CREATE SCHEMA IF NOT EXISTS "ice"."sales";
CALL "ice".system.register_table(schema_name => 'sales', table_name => 'orders', table_location => 's3://bucket/wh/sales/orders', metadata_file_name => 'v1.metadata.json');
```

The Iceberg connector must allow it: `iceberg.register-table-procedure.enabled=true`.

## Snowflake (Iceberg tables from object storage)

```sql
CREATE SCHEMA IF NOT EXISTS "sales";
CREATE ICEBERG TABLE "sales"."orders" EXTERNAL_VOLUME = 'my_volume' CATALOG = 'my_object_store_catalog' METADATA_FILE_PATH = 'sales/orders/metadata/v1.metadata.json';
```

You need an external volume that points at the folder we generated into, and a catalog
integration for Iceberg files in object storage (`CATALOG_SOURCE = OBJECT_STORE`).

## Delta tables

- Spark: `CREATE TABLE IF NOT EXISTS ... USING DELTA LOCATION '...'`
- Trino (Delta Lake connector): `CALL "delta".system.register_table(schema_name => ..., table_name => ..., table_location => ...)`

## Databricks (Unity Catalog, Delta tables)

```sql
CREATE SCHEMA IF NOT EXISTS `main`.`default`;
CREATE TABLE IF NOT EXISTS `main`.`default`.`orders` USING DELTA LOCATION 's3://bucket/wh/orders';
```

`main` is your Unity catalog. The folder must be on cloud storage (S3, ADLS or GCS) inside an
external location you can create tables in.

Unity Catalog cannot register Iceberg tables that were written elsewhere: Databricks reads such
tables through catalog federation. Register them in AWS Glue, a Hive metastore or Snowflake first,
then add that catalog to Databricks as a foreign catalog. Or ask us for Delta tables instead.

## AWS Glue Data Catalog (for Athena, EMR, Glue jobs)

Glue tables are created through the Glue API, not SQL. We give you the requests as JSON; run them
with the AWS SDK, for example in Python:

```python
import boto3

glue = boto3.client("glue")
for r in requests:          # the list we give you
    getattr(glue, r["operation"])(**r["request"])
```

Each Iceberg table is a Glue table with `table_type` `ICEBERG` and its `metadata_location`, the
same way Iceberg's own Glue catalog stores tables. Each Delta table is a Glue table with
`table_type` `DELTA` and its folder, as Athena expects; Athena reads its columns from the Delta log.
Glue names are lowercase letters, digits and `_`, and Glue databases have one level: we map
schemas such as `shop.sales` to one name you choose.

## Iceberg REST catalogs (Polaris, Nessie, Lakekeeper and others)

For a catalog that speaks the Iceberg REST protocol we give you HTTP requests: one per schema
(create the namespace), then one per table:

```
POST /v1/{prefix}/namespaces/sales/register
{"name": "orders", "metadata-location": "s3://bucket/wh/sales/orders/metadata/v1.metadata.json"}
```

Send them with your catalog's address and your usual sign-in token. `{prefix}` is your catalog's
prefix, if it has one.
