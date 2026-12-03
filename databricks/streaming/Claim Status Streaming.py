# Databricks notebook source
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Claim Status Streaming — InsureSight
# MAGIC
# MAGIC Streams claim-status JSON events from ADLS through the medallion layers: Auto Loader into `workspace.bronze.claim_status_events_stream`, deduplicated streaming into `workspace.silver.claim_status_events_stream`, and a MERGE that maintains the current status per claim in `workspace.gold.claim_current_status`.

# COMMAND ----------

# DBTITLE 1,Install dependencies
# MAGIC %pip install azure-identity azure-storage-file-datalake

# COMMAND ----------

# DBTITLE 1,Create streaming volume
# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC workspace.bronze.insuresight_streaming;

# COMMAND ----------

# DBTITLE 1,Create streaming volume folders
volume_path = "/Volumes/workspace/bronze/insuresight_streaming"

dbutils.fs.mkdirs(f"{volume_path}/incoming")
dbutils.fs.mkdirs(f"{volume_path}/autoloader_schema")
dbutils.fs.mkdirs(f"{volume_path}/checkpoints")

print("InsureSight streaming volume folders created.")

# COMMAND ----------

# DBTITLE 1,ADLS copy header
# MAGIC %md
# MAGIC ## 1. Copy claim-status events from ADLS

# COMMAND ----------

# DBTITLE 1,Create ADLS service client
from azure.identity import ClientSecretCredential
from azure.storage.filedatalake import DataLakeServiceClient

TENANT_ID = "0027c8d8-baf6-4547-a338-cd7a8a6b7fcd"
CLIENT_ID = "5b9b5637-d466-4f97-8997-a57cdb5a262c"

CLIENT_SECRET = dbutils.secrets.get(
    scope="insuresight-secrets",
    key="adls-client-secret"
)

STORAGE_ACCOUNT = "roopakdataengdev2026"
FILESYSTEM = "insuresight"

credential = ClientSecretCredential(
    tenant_id=TENANT_ID,
    client_id=CLIENT_ID,
    client_secret=CLIENT_SECRET
)

service_client = DataLakeServiceClient(
    account_url=f"https://{STORAGE_ACCOUNT}.dfs.core.windows.net",
    credential=credential
)

filesystem_client = service_client.get_file_system_client(
    FILESYSTEM
)

print("Connected to InsureSight ADLS.")

# COMMAND ----------

# DBTITLE 1,Copy event JSON files from ADLS
from pathlib import Path

SOURCE_FOLDER = "streaming/claim_status_events"

DESTINATION_FOLDER = (
    "/Volumes/workspace/bronze/"
    "insuresight_streaming/incoming"
)

dbutils.fs.mkdirs(DESTINATION_FOLDER)

paths = filesystem_client.get_paths(
    path=SOURCE_FOLDER,
    recursive=True
)

copied_count = 0

for item in paths:

    if item.is_directory:
        continue

    if not item.name.endswith(".json"):
        continue

    file_name = item.name.split("/")[-1]

    local_path = f"{DESTINATION_FOLDER}/{file_name}"

    file_client = filesystem_client.get_file_client(item.name)

    file_data = file_client.download_file().readall()

    with open(local_path, "wb") as output_file:
        output_file.write(file_data)

    copied_count += 1

print(f"Files copied from ADLS: {copied_count}")

# COMMAND ----------

# DBTITLE 1,Verify copied files
display(dbutils.fs.ls(DESTINATION_FOLDER))

# COMMAND ----------

# DBTITLE 1,Bronze streaming header
# MAGIC %md
# MAGIC ## 2. Bronze streaming table (Auto Loader)

# COMMAND ----------

# DBTITLE 1,Define claim-status event schema
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType
)

event_schema = StructType([
    StructField("history_id", LongType(), True),
    StructField("claim_id", LongType(), True),
    StructField("previous_status", StringType(), True),
    StructField("new_status", StringType(), True),
    StructField("status_reason", StringType(), True),
    StructField("changed_by", StringType(), True),
    StructField("effective_timestamp", TimestampType(), True),
    StructField("created_at", TimestampType(), True),
    StructField("updated_at", TimestampType(), True),
    StructField("event_id", StringType(), True),
    StructField("source_system", StringType(), True)
])

print("Claim-status event schema defined.")

# COMMAND ----------

# DBTITLE 1,Configure Auto Loader stream
incoming_path = (
    "/Volumes/workspace/bronze/"
    "insuresight_streaming/incoming"
)

schema_path = (
    "/Volumes/workspace/bronze/"
    "insuresight_streaming/autoloader_schema"
)

checkpoint_path = (
    "/Volumes/workspace/bronze/"
    "insuresight_streaming/checkpoints/bronze"
)

claim_events_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_path)
    .schema(event_schema)
    .load(incoming_path)
)

claim_events_stream.printSchema()

# COMMAND ----------

# DBTITLE 1,Write Bronze streaming table
from pyspark.sql.functions import current_timestamp

bronze_events = (
    claim_events_stream
    .withColumn("_ingestion_timestamp", current_timestamp())
)

bronze_query = (
    bronze_events.writeStream
    .format("delta")
    .option("checkpointLocation", checkpoint_path)
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable("workspace.bronze.claim_status_events_stream")
)

bronze_query.awaitTermination()

print("Streaming events successfully written to Bronze.")

# COMMAND ----------

# DBTITLE 1,Verify Bronze streaming counts
# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_events,
# MAGIC     COUNT(DISTINCT event_id) AS unique_events,
# MAGIC     COUNT(DISTINCT claim_id) AS affected_claims
# MAGIC FROM workspace.bronze.claim_status_events_stream;

# COMMAND ----------

# DBTITLE 1,Preview Bronze streaming events
# MAGIC %sql
# MAGIC SELECT
# MAGIC     event_id,
# MAGIC     history_id,
# MAGIC     claim_id,
# MAGIC     previous_status,
# MAGIC     new_status,
# MAGIC     effective_timestamp,
# MAGIC     _ingestion_timestamp
# MAGIC FROM workspace.bronze.claim_status_events_stream
# MAGIC ORDER BY history_id
# MAGIC LIMIT 20;

# COMMAND ----------

# DBTITLE 1,Silver streaming header
# MAGIC %md
# MAGIC ## 3. Silver streaming table
# MAGIC
# MAGIC Deduplicates events by `event_id` and appends them to the Silver streaming table.

# COMMAND ----------

# DBTITLE 1,Initialize Silver streaming table
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC workspace.silver.claim_status_events_stream
# MAGIC USING DELTA
# MAGIC AS
# MAGIC SELECT *
# MAGIC FROM workspace.bronze.claim_status_events_stream
# MAGIC WHERE 1 = 0;

# COMMAND ----------

# DBTITLE 1,Process Silver streaming events
silver_checkpoint = (
    "/Volumes/workspace/bronze/"
    "insuresight_streaming/checkpoints/silver"
)

bronze_stream = (
    spark.readStream
    .table("workspace.bronze.claim_status_events_stream")
)

silver_stream = bronze_stream.dropDuplicates(
    ["event_id"]
)

silver_query = (
    silver_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", silver_checkpoint)
    .trigger(availableNow=True)
    .toTable("workspace.silver.claim_status_events_stream")
)

silver_query.awaitTermination()

print("Silver streaming events processed successfully.")

# COMMAND ----------

# DBTITLE 1,Compare Bronze and Silver streaming counts
# MAGIC %sql
# MAGIC SELECT
# MAGIC     'BRONZE' AS layer,
# MAGIC     COUNT(*) AS records,
# MAGIC     COUNT(DISTINCT event_id) AS unique_events
# MAGIC FROM workspace.bronze.claim_status_events_stream
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'SILVER' AS layer,
# MAGIC     COUNT(*) AS records,
# MAGIC     COUNT(DISTINCT event_id) AS unique_events
# MAGIC FROM workspace.silver.claim_status_events_stream;

# COMMAND ----------

# DBTITLE 1,Gold current status header
# MAGIC %md
# MAGIC ## 4. Gold — current claim status
# MAGIC
# MAGIC MERGEs the latest event per claim into `workspace.gold.claim_current_status`.

# COMMAND ----------

# DBTITLE 1,Create Gold claim_current_status table
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.gold.claim_current_status (
# MAGIC     claim_id BIGINT,
# MAGIC     history_id BIGINT,
# MAGIC     event_id STRING,
# MAGIC     previous_status STRING,
# MAGIC     current_status STRING,
# MAGIC     status_reason STRING,
# MAGIC     changed_by STRING,
# MAGIC     effective_timestamp TIMESTAMP,
# MAGIC     last_updated_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# DBTITLE 1,Merge latest status per claim into Gold
# MAGIC %sql MERGE INTO workspace.gold.claim_current_status AS target
# MAGIC
# MAGIC USING (
# MAGIC
# MAGIC     SELECT
# MAGIC         history_id,
# MAGIC         claim_id,
# MAGIC         event_id,
# MAGIC         previous_status,
# MAGIC         new_status AS current_status,
# MAGIC         status_reason,
# MAGIC         changed_by,
# MAGIC         effective_timestamp,
# MAGIC         current_timestamp() AS last_updated_at
# MAGIC
# MAGIC     FROM (
# MAGIC
# MAGIC         SELECT
# MAGIC             history_id,
# MAGIC             claim_id,
# MAGIC             event_id,
# MAGIC             previous_status,
# MAGIC             new_status,
# MAGIC             status_reason,
# MAGIC             changed_by,
# MAGIC             effective_timestamp,
# MAGIC
# MAGIC             ROW_NUMBER() OVER (
# MAGIC                 PARTITION BY claim_id
# MAGIC                 ORDER BY
# MAGIC                     effective_timestamp DESC,
# MAGIC                     history_id DESC
# MAGIC             ) AS row_num
# MAGIC
# MAGIC         FROM workspace.silver.claim_status_events_stream
# MAGIC
# MAGIC         WHERE claim_id IS NOT NULL
# MAGIC           AND history_id IS NOT NULL
# MAGIC
# MAGIC     ) ranked
# MAGIC
# MAGIC     WHERE row_num = 1
# MAGIC
# MAGIC ) AS source
# MAGIC
# MAGIC ON target.claim_id = source.claim_id
# MAGIC
# MAGIC WHEN MATCHED AND (
# MAGIC
# MAGIC     source.effective_timestamp > target.effective_timestamp
# MAGIC
# MAGIC     OR (
# MAGIC
# MAGIC         source.effective_timestamp = target.effective_timestamp
# MAGIC         AND source.history_id > target.history_id
# MAGIC
# MAGIC     )
# MAGIC
# MAGIC )
# MAGIC
# MAGIC THEN UPDATE SET
# MAGIC
# MAGIC     target.history_id = source.history_id,
# MAGIC     target.event_id = source.event_id,
# MAGIC     target.previous_status = source.previous_status,
# MAGIC     target.current_status = source.current_status,
# MAGIC     target.status_reason = source.status_reason,
# MAGIC     target.changed_by = source.changed_by,
# MAGIC     target.effective_timestamp = source.effective_timestamp,
# MAGIC     target.last_updated_at = source.last_updated_at
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT (
# MAGIC
# MAGIC     claim_id,
# MAGIC     history_id,
# MAGIC     event_id,
# MAGIC     previous_status,
# MAGIC     current_status,
# MAGIC     status_reason,
# MAGIC     changed_by,
# MAGIC     effective_timestamp,
# MAGIC     last_updated_at
# MAGIC
# MAGIC )
# MAGIC
# MAGIC VALUES (
# MAGIC
# MAGIC     source.claim_id,
# MAGIC     source.history_id,
# MAGIC     source.event_id,
# MAGIC     source.previous_status,
# MAGIC     source.current_status,
# MAGIC     source.status_reason,
# MAGIC     source.changed_by,
# MAGIC     source.effective_timestamp,
# MAGIC     source.last_updated_at
# MAGIC
# MAGIC );

# COMMAND ----------

# DBTITLE 1,Verify Gold claim counts
# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_claims,
# MAGIC     COUNT(DISTINCT claim_id) AS unique_claims
# MAGIC FROM workspace.gold.claim_current_status;

# COMMAND ----------

# DBTITLE 1,Compare records across layers
# MAGIC %sql 
# MAGIC
# MAGIC SELECT 'Bronze' AS layer, COUNT(*) AS total_records
# MAGIC FROM workspace.bronze.claim_status_events_stream
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Silver', COUNT(*)
# MAGIC FROM workspace.silver.claim_status_events_stream
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'Gold', COUNT(*)
# MAGIC FROM workspace.gold.claim_current_status;

# COMMAND ----------

# DBTITLE 1,Check duplicates, mismatches and status distribution
# MAGIC %sql
# MAGIC SELECT claim_id, COUNT(*) AS occurrences
# MAGIC FROM workspace.gold.claim_current_status
# MAGIC GROUP BY claim_id
# MAGIC HAVING COUNT(*) > 1;
# MAGIC
# MAGIC WITH latest_events AS (
# MAGIC     SELECT
# MAGIC         claim_id,
# MAGIC         history_id,
# MAGIC         new_status,
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             PARTITION BY claim_id
# MAGIC             ORDER BY effective_timestamp DESC, history_id DESC
# MAGIC         ) AS rn
# MAGIC     FROM workspace.silver.claim_status_events_stream
# MAGIC )
# MAGIC SELECT COUNT(*) AS mismatched_claims
# MAGIC FROM latest_events s
# MAGIC JOIN workspace.gold.claim_current_status g
# MAGIC     ON s.claim_id = g.claim_id
# MAGIC WHERE s.rn = 1
# MAGIC   AND (
# MAGIC       s.history_id <> g.history_id
# MAGIC       OR s.new_status <> g.current_status
# MAGIC   );
# MAGIC
# MAGIC
# MAGIC   SELECT
# MAGIC     current_status,
# MAGIC     COUNT(*) AS claim_count
# MAGIC FROM workspace.gold.claim_current_status
# MAGIC GROUP BY current_status
# MAGIC ORDER BY claim_count DESC;