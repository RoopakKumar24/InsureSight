# Databricks notebook source
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Silver Transformation — InsureSight
# MAGIC
# MAGIC Casts and validates the raw Bronze tables into typed `workspace.silver` tables: safe `try_cast` type conversion, primary-key validation, and deduplication by latest ingestion timestamp. Invalid and duplicate records are preserved in `workspace.quarantine`. Also runs the seven data-quality rules (DQ01–DQ07) and stores findings in `workspace.quarantine.dq_results`.

# COMMAND ----------

# DBTITLE 1,Create Silver and Quarantine schemas
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.quarantine")

print("Silver and Quarantine schemas ready!")

# COMMAND ----------

# DBTITLE 1,Define Silver transformation function

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Define key data types
type_rules = {
    "customers": {
        "customer_id": "BIGINT",
        "date_of_birth": "DATE"
    },
    "policies": {
        "policy_id": "BIGINT",
        "customer_id": "BIGINT",
        "premium_amount": "DECIMAL(18,2)",
        "coverage_amount": "DECIMAL(18,2)",
        "policy_start_date": "DATE",
        "policy_end_date": "DATE"
    },
    "claims": {
        "claim_id": "BIGINT",
        "policy_id": "BIGINT",
        "incident_date": "DATE",
        "claim_submission_date": "DATE",
        "claim_amount": "DECIMAL(18,2)"
    },
    "claim_assessments": {
        "assessment_id": "BIGINT",
        "claim_id": "BIGINT",
        "assessment_date": "DATE",
        "assessed_amount": "DECIMAL(18,2)",
        "approved_amount": "DECIMAL(18,2)"
    },
    "claim_payments": {
        "payment_id": "BIGINT",
        "claim_id": "BIGINT",
        "payment_amount": "DECIMAL(18,2)",
        "payment_date": "DATE"
    },
    "claim_status_history": {
        "history_id": "BIGINT",
        "claim_id": "BIGINT",
        "effective_timestamp": "TIMESTAMP"
    }
}

# Primary keys
primary_keys = {
    "customers": "customer_id",
    "policies": "policy_id",
    "claims": "claim_id",
    "claim_assessments": "assessment_id",
    "claim_payments": "payment_id",
    "claim_status_history": "history_id"
}

def build_silver_table(table_name):

    source = spark.table(f"workspace.bronze.{table_name}")

    # Convert configured columns safely
    for column, data_type in type_rules[table_name].items():
        source = source.withColumn(
            column,
            F.expr(f"try_cast(`{column}` AS {data_type})")
        )

    primary_key = primary_keys[table_name]

    # Identify invalid primary keys
    invalid = source.filter(F.col(primary_key).isNull())

    valid = source.filter(F.col(primary_key).isNotNull())

    # Deduplicate using latest ingestion timestamp
    window = (
        Window.partitionBy(primary_key)
        .orderBy(F.col("_ingestion_timestamp").desc())
    )

    ranked = valid.withColumn(
        "_row_number",
        F.row_number().over(window)
    )

    duplicates = ranked.filter(F.col("_row_number") > 1)

    clean = (
        ranked
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )

    # Preserve invalid records
    rejected = (
        invalid
        .withColumn("_rejection_reason", F.lit("NULL_OR_INVALID_PRIMARY_KEY"))
    )

    # Preserve duplicate records for investigation
    duplicate_rejected = (
        duplicates
        .drop("_row_number")
        .withColumn("_rejection_reason", F.lit("DUPLICATE_PRIMARY_KEY"))
    )

    quarantine = rejected.unionByName(
        duplicate_rejected,
        allowMissingColumns=True
    )

    # Write Silver table
    clean.write.format("delta").mode("overwrite").saveAsTable(
        f"workspace.silver.{table_name}"
    )

    # Write quarantine table
    quarantine.write.format("delta").mode("overwrite").saveAsTable(
        f"workspace.quarantine.{table_name}"
    )

    return {
        "table": table_name,
        "source_rows": source.count(),
        "silver_rows": clean.count(),
        "quarantine_rows": quarantine.count()
    }

# COMMAND ----------

# DBTITLE 1,Build all Silver tables
tables = [
    "customers",
    "policies",
    "claims",
    "claim_assessments",
    "claim_payments",
    "claim_status_history"
]

silver_results = []

for table in tables:
    result = build_silver_table(table)
    silver_results.append(result)

    print(
        f"{table}: "
        f"Source={result['source_rows']}, "
        f"Silver={result['silver_rows']}, "
        f"Quarantine={result['quarantine_rows']}"
    )

# COMMAND ----------

# DBTITLE 1,Verify Silver row counts
# MAGIC %sql
# MAGIC SELECT 'customers' AS table_name, COUNT(*) AS records
# MAGIC FROM workspace.silver.customers
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'policies', COUNT(*)
# MAGIC FROM workspace.silver.policies
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'claims', COUNT(*)
# MAGIC FROM workspace.silver.claims
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'claim_assessments', COUNT(*)
# MAGIC FROM workspace.silver.claim_assessments
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'claim_payments', COUNT(*)
# MAGIC FROM workspace.silver.claim_payments
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'claim_status_history', COUNT(*)
# MAGIC FROM workspace.silver.claim_status_history;

# COMMAND ----------

# DBTITLE 1,Data quality header
# MAGIC %md
# MAGIC ## Data quality checks (DQ01–DQ07)
# MAGIC
# MAGIC Runs seven quality rules across the Silver and Bronze tables and stores standardized findings in `workspace.quarantine.dq_results`.

# COMMAND ----------

# DBTITLE 1,Initialize DQ results table
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from functools import reduce

# Create the quarantine schema if it does not exist
spark.sql("""
CREATE SCHEMA IF NOT EXISTS workspace.quarantine
""")

# Standardized output structure for every rule
dq_schema = """
    rule_id STRING,
    entity STRING,
    record_key STRING,
    severity STRING,
    details STRING,
    detected_at TIMESTAMP
"""

empty_df = spark.createDataFrame([], dq_schema)

empty_df.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.quarantine.dq_results")

print("DQ results table created successfully")

# COMMAND ----------

# DBTITLE 1,Define DQ result helper
def add_dq_result(
    rule_id,
    entity,
    dataframe,
    key_column,
    details_column,
    severity="HIGH"
):
    return dataframe.select(
        F.lit(rule_id).alias("rule_id"),
        F.lit(entity).alias("entity"),
        F.col(key_column).cast("string").alias("record_key"),
        F.lit(severity).alias("severity"),
        F.col(details_column).cast("string").alias("details"),
        F.current_timestamp().alias("detected_at")
    )

# COMMAND ----------

# DBTITLE 1,Run DQ rules DQ01-DQ07
# Load Silver tables
customers = spark.table("workspace.silver.customers")
policies = spark.table("workspace.silver.policies")
claims = spark.table("workspace.silver.claims")
assessments = spark.table("workspace.silver.claim_assessments")
payments = spark.table("workspace.silver.claim_payments")
status_history = spark.table("workspace.silver.claim_status_history")

dq_results = []

# --------------------------------------------------
# DQ01: Missing primary keys in Bronze
# --------------------------------------------------

primary_key_checks = [
    ("customers", "customer_id"),
    ("policies", "policy_id"),
    ("claims", "claim_id"),
    ("claim_assessments", "assessment_id"),
    ("claim_payments", "payment_id"),
    ("claim_status_history", "history_id")
]

for table_name, primary_key in primary_key_checks:

    df = spark.table(f"workspace.bronze.{table_name}")

    invalid = (
        df.filter(
            F.col(primary_key).isNull() |
            (F.trim(F.col(primary_key).cast("string")) == "")
        )
        .withColumn("record_key", F.lit("MISSING"))
        .withColumn(
            "dq_details",
            F.lit(f"Missing primary key: {primary_key}")
        )
    )

    dq_results.append(
        add_dq_result(
            "DQ01",
            table_name,
            invalid,
            "record_key",
            "dq_details"
        )
    )


# --------------------------------------------------
# DQ02: Duplicate claim numbers
# --------------------------------------------------

duplicate_claims = (
    claims.groupBy("claim_number")
    .agg(F.count("*").alias("duplicate_count"))
    .filter(F.col("duplicate_count") > 1)
    .withColumn(
        "dq_details",
        F.concat(
            F.lit("Duplicate claim number. Count: "),
            F.col("duplicate_count").cast("string")
        )
    )
)

dq_results.append(
    add_dq_result(
        "DQ02",
        "claims",
        duplicate_claims,
        "claim_number",
        "dq_details"
    )
)


# --------------------------------------------------
# DQ03: Duplicate payment transaction references
# --------------------------------------------------

duplicate_references = (
    payments
    .filter(
        F.col("transaction_reference").isNotNull() &
        (F.trim(F.col("transaction_reference")) != "")
    )
    .groupBy("transaction_reference")
    .agg(F.count("*").alias("duplicate_count"))
    .filter(F.col("duplicate_count") > 1)
    .withColumn(
        "dq_details",
        F.concat(
            F.lit("Duplicate payment transaction reference. Count: "),
            F.col("duplicate_count").cast("string")
        )
    )
)

dq_results.append(
    add_dq_result(
        "DQ03",
        "claim_payments",
        duplicate_references,
        "transaction_reference",
        "dq_details"
    )
)


# --------------------------------------------------
# Prepare latest assessment per claim
# --------------------------------------------------

assessment_window = (
    Window.partitionBy("claim_id")
    .orderBy(
        F.col("assessment_date").desc_nulls_last(),
        F.col("assessment_id").desc()
    )
)

latest_assessments = (
    assessments
    .withColumn(
        "row_num",
        F.row_number().over(assessment_window)
    )
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)


# --------------------------------------------------
# DQ04: Payments exceed approved amount
# --------------------------------------------------

successful_payments = (
    payments
    .filter(
        F.lower(F.trim(F.col("payment_status"))).isin(
            "success", "completed", "paid", "settled"
        )
    )
    .groupBy("claim_id")
    .agg(
        F.sum("payment_amount").alias("total_paid")
    )
)

overpayments = (
    claims
    .join(
        latest_assessments.select(
            "claim_id",
            "approved_amount"
        ),
        "claim_id",
        "left"
    )
    .join(successful_payments, "claim_id", "left")
    .fillna({"total_paid": 0})
    .filter(
        F.col("approved_amount").isNotNull() &
        (F.col("total_paid") > F.col("approved_amount"))
    )
    .withColumn(
        "dq_details",
        F.concat(
            F.lit("Paid amount exceeds approved amount. Paid: "),
            F.col("total_paid").cast("string"),
            F.lit(", Approved: "),
            F.col("approved_amount").cast("string")
        )
    )
)

dq_results.append(
    add_dq_result(
        "DQ04",
        "claims",
        overpayments,
        "claim_id",
        "dq_details",
        "CRITICAL"
    )
)


# --------------------------------------------------
# DQ05: Claims without assessments
# --------------------------------------------------

claims_without_assessment = (
    claims.join(
        assessments.select("claim_id").distinct(),
        "claim_id",
        "left_anti"
    )
    .withColumn(
        "dq_details",
        F.lit("Claim has no associated assessment record")
    )
)

dq_results.append(
    add_dq_result(
        "DQ05",
        "claims",
        claims_without_assessment,
        "claim_id",
        "dq_details"
    )
)


# --------------------------------------------------
# DQ06: Claims outside policy coverage period
# --------------------------------------------------

policy_mismatches = (
    claims.alias("c")
    .join(
        policies.alias("p"),
        F.col("c.policy_id") == F.col("p.policy_id"),
        "inner"
    )
    .filter(
        (F.col("c.incident_date") < F.col("p.policy_start_date")) |
        (F.col("c.incident_date") > F.col("p.policy_end_date"))
    )
    .select(
        F.col("c.claim_id").alias("claim_id"),
        F.lit(
            "Incident date falls outside policy coverage period"
        ).alias("dq_details")
    )
)

dq_results.append(
    add_dq_result(
        "DQ06",
        "claims",
        policy_mismatches,
        "claim_id",
        "dq_details",
        "CRITICAL"
    )
)


# --------------------------------------------------
# DQ07: Settlement takes more than 30 days
# --------------------------------------------------

first_settlement = (
    status_history
    .filter(
        F.upper(F.trim(F.col("new_status"))) == "SETTLED"
    )
    .groupBy("claim_id")
    .agg(
        F.min("effective_timestamp").alias("settled_at")
    )
)

delayed_settlements = (
    claims
    .join(first_settlement, "claim_id", "inner")
    .withColumn(
        "settlement_days",
        F.datediff(
            F.to_date("settled_at"),
            F.to_date("claim_submission_date")
        )
    )
    .filter(F.col("settlement_days") > 30)
    .withColumn(
        "dq_details",
        F.concat(
            F.lit("Settlement took "),
            F.col("settlement_days").cast("string"),
            F.lit(" days; threshold is 30 days")
        )
    )
)

dq_results.append(
    add_dq_result(
        "DQ07",
        "claims",
        delayed_settlements,
        "claim_id",
        "dq_details",
        "MEDIUM"
    )
)


# --------------------------------------------------
# Combine all rules and save results
# --------------------------------------------------

final_dq_results = reduce(
    lambda df1, df2: df1.unionByName(df2),
    dq_results
)

final_dq_results.write.format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.quarantine.dq_results")

print("All seven data-quality rules executed successfully.")
print("Total findings:", final_dq_results.count())

# COMMAND ----------

# DBTITLE 1,Summarize DQ findings by rule
# MAGIC %sql
# MAGIC SELECT
# MAGIC     rule_id,
# MAGIC     entity,
# MAGIC     severity,
# MAGIC     COUNT(*) AS findings
# MAGIC FROM workspace.quarantine.dq_results
# MAGIC GROUP BY rule_id, entity, severity
# MAGIC ORDER BY rule_id;

# COMMAND ----------

# DBTITLE 1,Review DQ findings by severity
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.quarantine.dq_results
# MAGIC ORDER BY
# MAGIC     CASE severity
# MAGIC         WHEN 'CRITICAL' THEN 1
# MAGIC         WHEN 'HIGH' THEN 2
# MAGIC         WHEN 'MEDIUM' THEN 3
# MAGIC         ELSE 4
# MAGIC     END,
# MAGIC     rule_id;