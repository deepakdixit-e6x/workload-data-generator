# Using the generated tables in your own catalog

**Draft: Spark checked (Spark 4.1 with Iceberg 1.12 runtime, Iceberg tables); Trino and Snowflake
statements are not yet checked against a live engine; Delta statements were not run.**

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

Athena and Glue (registering through the Glue API) are planned.
