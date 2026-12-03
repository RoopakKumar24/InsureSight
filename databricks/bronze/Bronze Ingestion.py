# Databricks notebook source
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Bronze Ingestion — InsureSight
# MAGIC
# MAGIC Ingests raw MySQL CSV extracts from ADLS into `workspace.bronze` Delta tables: full loads from `landing/`, incremental batches from `incremental/` with a `processed_batches` ledger and Delta MERGE. Source values are preserved as strings with ingestion metadata.

# COMMAND ----------

# DBTITLE 1,Install dependencies
# MAGIC %pip install azure-identity azure-storage-file-datalake

# COMMAND ----------

# DBTITLE 1,ADLS connection header
# MAGIC %md
# MAGIC ## 1. ADLS connection

# COMMAND ----------

# DBTITLE 1,Create ADLS service client
from azure.identity import ClientSecretCredential
from azure.storage.filedatalake import DataLakeServiceClient

# Azure configuration
storage_account = "roopakdataengdev2026"
container_name = "insuresight"

tenant_id = "0027c8d8-baf6-4547-a338-cd7a8a6b7fcd"
client_id = "5b9b5637-d466-4f97-8997-a57cdb5a262c"

# Retrieve secret securely
client_secret = dbutils.secrets.get(
    scope="insuresight-secrets",
    key="adls-client-secret"
)

# Create OAuth credential
credential = ClientSecretCredential(
    tenant_id=tenant_id,
    client_id=client_id,
    client_secret=client_secret
)

# Create ADLS client
service_client = DataLakeServiceClient(
    account_url=f"https://{storage_account}.dfs.core.windows.net",
    credential=credential
)

# Get container
filesystem_client = service_client.get_file_system_client(
    file_system=container_name
)

print("ADLS client configured successfully!")

del client_secret

# COMMAND ----------

# DBTITLE 1,Test ADLS connection
try:
    paths = list(filesystem_client.get_paths())

    print("ADLS connection successful!")
    print("Total entries:", len(paths))

    for path in paths:
        print(
            f"{path.name} | "
            f"Directory: {path.is_directory} | "
            f"Size: {path.content_length}"
        )

except Exception as e:
    print("ADLS access error:", str(e)[:1500])

# COMMAND ----------

# DBTITLE 1,Full load header
# MAGIC %md
# MAGIC ## 2. Full load — landing CSVs to Bronze

# COMMAND ----------

# DBTITLE 1,Create Bronze schema
spark.sql("""
CREATE SCHEMA IF NOT EXISTS workspace.bronze
""")

# COMMAND ----------

# DBTITLE 1,Define full-load ingestion function
import pandas as pd
import io

from pyspark.sql.functions import (
    current_timestamp,
    lit
)

def load_adls_csv_to_bronze(table_name):

    print(f"\nStarting ingestion: {table_name}")

    # 1. Identify source file
    source_path = f"landing/{table_name}/{table_name}.csv"

    # 2. Download file from ADLS
    file_client = filesystem_client.get_file_client(source_path)

    file_bytes = file_client.download_file().readall()

    # 3. Read CSV while preserving source values as strings
    pdf = pd.read_csv(
        io.BytesIO(file_bytes),
        dtype=str,
        keep_default_na=False
    )

    # 4. Convert to Spark DataFrame
    df = spark.createDataFrame(pdf)

    # 5. Add ingestion metadata
    bronze_df = (
        df
        .withColumn("_source_system", lit("mysql"))
        .withColumn("_source_file", lit(source_path))
        .withColumn("_ingestion_timestamp", current_timestamp())
    )

    # 6. Write as Delta table
    target_table = f"workspace.bronze.{table_name}"

    (
        bronze_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

    # 7. Report results
    row_count = spark.table(target_table).count()

    print(f"Successfully loaded: {target_table}")
    print(f"Rows loaded: {row_count}")

    return row_count

# COMMAND ----------

# DBTITLE 1,Run full load for all tables
tables_to_load = [
    "policies",
    "claims",
    "claim_assessments",
    "claim_payments",
    "claim_status_history"
]

bronze_results = {}

for table in tables_to_load:

    count = load_adls_csv_to_bronze(table)

    bronze_results[table] = count

# COMMAND ----------

# DBTITLE 1,Verify Bronze row counts
bronze_tables = [
    "customers",
    "policies",
    "claims",
    "claim_assessments",
    "claim_payments",
    "claim_status_history"
]

for table in bronze_tables:

    full_table_name = f"workspace.bronze.{table}"

    count = spark.table(full_table_name).count()

    print(f"{table:25} | {count:10} rows")

# COMMAND ----------

# DBTITLE 1,Inspect Bronze claims schema
spark.table("workspace.bronze.claims").printSchema()

# COMMAND ----------

# DBTITLE 1,Incremental ingestion header
# MAGIC %md
# MAGIC ## 3. Incremental ingestion — batch ledger + Delta MERGE
# MAGIC
# MAGIC Processes CSV batches from `incremental/<table>/`, skipping batches already recorded in `workspace.bronze.processed_batches`, and merges new/updated rows into the Bronze tables by primary key.

# COMMAND ----------

# DBTITLE 1,Create processed_batches ledger
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.bronze.processed_batches (
# MAGIC     table_name STRING,
# MAGIC     batch_id STRING,
# MAGIC     file_path STRING,
# MAGIC     rows_read BIGINT,
# MAGIC     processed_at TIMESTAMP,
# MAGIC     processing_status STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# DBTITLE 1,Import incremental-processing dependencies
import pandas as pd

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StringType

from delta.tables import DeltaTable

# COMMAND ----------

# DBTITLE 1,Define primary keys
primary_keys = {
    "customers": "customer_id",
    "policies": "policy_id",
    "claims": "claim_id",
    "claim_assessments": "assessment_id",
    "claim_payments": "payment_id",
    "claim_status_history": "history_id"
}

tables = list(primary_keys.keys())

print("Incremental configuration ready.")

# COMMAND ----------

# DBTITLE 1,Define incremental processing function
def process_incremental_table(table_name):

    print(f"\nProcessing table: {table_name}")

    target_table = f"workspace.bronze.{table_name}"

    primary_key = primary_keys[table_name]

    # --------------------------------------------------
    # 1. Get the existing Bronze table schema
    # --------------------------------------------------

    target_schema = spark.table(target_table).schema

    # --------------------------------------------------
    # 2. Find incremental CSV files in ADLS
    # --------------------------------------------------

    folder_path = f"incremental/{table_name}"

    paths = filesystem_client.get_paths(path=folder_path)

    csv_files = [
        path.name
        for path in paths
        if not path.is_directory and path.name.endswith(".csv")
    ]

    print(f"Found {len(csv_files)} CSV files")

    # --------------------------------------------------
    # 3. Process each batch
    # --------------------------------------------------

    for file_path in csv_files:

        batch_id = file_path.split("/")[-2]

        print(f"\nReading batch: {batch_id}")

        # --------------------------------------------------
        # 4. Check whether batch was already processed
        # --------------------------------------------------

        already_processed = (
            spark.table("workspace.bronze.processed_batches")
            .filter(
                (F.col("table_name") == table_name) &
                (F.col("batch_id") == batch_id) &
                (F.col("processing_status") == "SUCCESS")
            )
            .count()
        )

        if already_processed > 0:

            print(f"Skipping already processed batch: {batch_id}")
            continue

        # --------------------------------------------------
        # 5. Download CSV from ADLS
        # --------------------------------------------------

        file_client = filesystem_client.get_file_client(file_path)

        download = file_client.download_file()

        file_bytes = download.readall()

        import io

        pdf = pd.read_csv(
            io.BytesIO(file_bytes),
            dtype=str
        )

        rows_read = len(pdf)

        print(f"Rows read: {rows_read}")

        # --------------------------------------------------
        # 6. Handle empty batches
        # --------------------------------------------------

        if rows_read == 0:

            print("Empty batch. Recording successful processing.")

            empty_record = spark.createDataFrame(
                [(
                    table_name,
                    batch_id,
                    file_path,
                    0,
                    None,
                    "SUCCESS"
                )],
                schema="""
                    table_name STRING,
                    batch_id STRING,
                    file_path STRING,
                    rows_read BIGINT,
                    processed_at TIMESTAMP,
                    processing_status STRING
                """
            ).withColumn(
                "processed_at",
                F.current_timestamp()
            )

            empty_record.write.format("delta").mode("append").saveAsTable(
                "workspace.bronze.processed_batches"
            )

            continue

        # --------------------------------------------------
        # 7. Convert Pandas DataFrame to Spark DataFrame
        # --------------------------------------------------

        incoming = spark.createDataFrame(pdf)

        # --------------------------------------------------
        # 8. Add Bronze metadata
        # --------------------------------------------------

        incoming = (
            incoming
            .withColumn("_source_system", F.lit("mysql"))
            .withColumn("_source_file", F.lit(file_path))
            .withColumn("_ingestion_timestamp", F.current_timestamp())
        )

        # --------------------------------------------------
        # 9. Align columns and safely cast data types
        # --------------------------------------------------

        for field in target_schema.fields:

            column_name = field.name

            if column_name in incoming.columns:

                if isinstance(field.dataType, StringType):

                    incoming = incoming.withColumn(
                        column_name,
                        F.col(column_name).cast("string")
                    )

                else:

                    target_type = field.dataType.simpleString()

                    incoming = incoming.withColumn(
                        column_name,
                        F.expr(
                            f"try_cast(NULLIF(TRIM(`{column_name}`), '') AS {target_type})"
                        )
                    )

            else:

                incoming = incoming.withColumn(
                    column_name,
                    F.lit(None).cast(field.dataType)
                )

        # Keep exactly the target Bronze table columns
        incoming = incoming.select(
            *[field.name for field in target_schema.fields]
        )

        # --------------------------------------------------
        # 10. Remove records without a primary key
        # --------------------------------------------------

        incoming = incoming.filter(
            F.col(primary_key).isNotNull()
        )

        # --------------------------------------------------
        # 11. Deduplicate records within the batch
        # --------------------------------------------------

        if "updated_at" in incoming.columns:

            window_spec = (
                Window
                .partitionBy(primary_key)
                .orderBy(
                    F.col("updated_at").desc_nulls_last(),
                    F.col("_ingestion_timestamp").desc()
                )
            )

            incoming = (
                incoming
                .withColumn(
                    "_row_number",
                    F.row_number().over(window_spec)
                )
                .filter(F.col("_row_number") == 1)
                .drop("_row_number")
            )

        else:

            incoming = incoming.dropDuplicates([primary_key])

        rows_to_merge = incoming.count()

        print(f"Rows ready for MERGE: {rows_to_merge}")

        # --------------------------------------------------
        # 12. Perform Delta MERGE
        # --------------------------------------------------

        delta_table = DeltaTable.forName(
            spark,
            target_table
        )

        merge_condition = (
            f"target.{primary_key} = source.{primary_key}"
        )

        update_condition = """
            source.updated_at IS NOT NULL
            AND (
                target.updated_at IS NULL
                OR source.updated_at > target.updated_at
            )
        """

        update_columns = {
            column: f"source.`{column}`"
            for column in incoming.columns
            if column != primary_key
        }

        insert_columns = {
            column: f"source.`{column}`"
            for column in incoming.columns
        }

        (
            delta_table.alias("target")
            .merge(
                incoming.alias("source"),
                merge_condition
            )
            .whenMatchedUpdate(
                condition=update_condition,
                set=update_columns
            )
            .whenNotMatchedInsert(
                values=insert_columns
            )
            .execute()
        )

        print(f"MERGE completed for {table_name}")

        # --------------------------------------------------
        # 13. Record successful batch in processing ledger
        # --------------------------------------------------

        batch_record = spark.createDataFrame(
            [(
                table_name,
                batch_id,
                file_path,
                rows_read,
                None,
                "SUCCESS"
            )],
            schema="""
                table_name STRING,
                batch_id STRING,
                file_path STRING,
                rows_read BIGINT,
                processed_at TIMESTAMP,
                processing_status STRING
            """
        ).withColumn(
            "processed_at",
            F.current_timestamp()
        )

        batch_record.write.format("delta").mode("append").saveAsTable(
            "workspace.bronze.processed_batches"
        )

        print(f"Batch successfully recorded: {batch_id}")

    print(f"\nCompleted incremental processing for {table_name}")

# COMMAND ----------

# DBTITLE 1,Run incremental processing for all tables
tables = [
    "customers",
    "policies",
    "claims",
    "claim_assessments",
    "claim_payments",
    "claim_status_history"
]

for table in tables:
    process_incremental_table(table)

# COMMAND ----------

# DBTITLE 1,Review processed batch ledger
# MAGIC %sql
# MAGIC SELECT
# MAGIC     table_name,
# MAGIC     COUNT(*) AS batches_processed,
# MAGIC     SUM(rows_read) AS total_rows_read,
# MAGIC     MAX(processed_at) AS last_processed_at
# MAGIC FROM workspace.bronze.processed_batches
# MAGIC WHERE processing_status = 'SUCCESS'
# MAGIC GROUP BY table_name
# MAGIC ORDER BY table_name;

# COMMAND ----------

# DBTITLE 1,Verify Bronze row counts after incremental load
# MAGIC %sql
# MAGIC SELECT 'customers' AS table_name, COUNT(*) AS total_rows
# MAGIC FROM workspace.bronze.customers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'policies', COUNT(*)
# MAGIC FROM workspace.bronze.policies
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'claims', COUNT(*)
# MAGIC FROM workspace.bronze.claims
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'claim_assessments', COUNT(*)
# MAGIC FROM workspace.bronze.claim_assessments
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'claim_payments', COUNT(*)
# MAGIC FROM workspace.bronze.claim_payments
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'claim_status_history', COUNT(*)
# MAGIC FROM workspace.bronze.claim_status_history;