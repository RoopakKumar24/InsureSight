# Databricks notebook source
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Gold Analytics — InsureSight
# MAGIC
# MAGIC Builds the Gold layer from the Silver tables: the `claims_360` wide table, payment reconciliation, claim leakage, settlement analytics, status metrics, end-to-end validation reports, DQ executive views, and DQ run-history/monitoring views.

# COMMAND ----------

# DBTITLE 1,Create Gold schema
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.gold;

# COMMAND ----------

# DBTITLE 1,Load Silver tables
# Load Silver Delta tables
claims = spark.table("workspace.silver.claims")
policies = spark.table("workspace.silver.policies")
customers = spark.table("workspace.silver.customers")

assessments = spark.table("workspace.silver.claim_assessments")
payments = spark.table("workspace.silver.claim_payments")
status_history = spark.table("workspace.silver.claim_status_history")

print("All six Silver tables loaded successfully.")

# COMMAND ----------

# DBTITLE 1,Build supporting DataFrames

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# 1. Latest assessment for each claim
assessment_window = Window.partitionBy("claim_id").orderBy(
    F.col("assessment_date").desc(),
    F.col("assessment_id").desc()
)

latest_assessments = (
    assessments
    .withColumn("_rn", F.row_number().over(assessment_window))
    .filter(F.col("_rn") == 1)
    .select(
        "claim_id",
        F.col("approved_amount").alias("approved_amount"),
        F.col("assessed_amount").alias("latest_assessed_amount"),
        F.col("assessment_status").alias("assessment_status")
    )
)

# 2. Aggregate all payments and successful payments
successful_statuses = [
    "success", "successful", "completed", "paid", "settled"
]

payment_aggregates = (
    payments
    .groupBy("claim_id")
    .agg(
        F.count("*").alias("payment_count"),

        F.sum("payment_amount").alias("total_payment_amount"),

        F.sum(
            F.when(
                F.lower(F.col("payment_status")).isin(*successful_statuses),
                F.col("payment_amount")
            ).otherwise(F.lit(0))
        ).alias("successful_payment_amount"),

        F.sum(
            F.when(
                F.lower(F.col("payment_status")).isin(*successful_statuses),
                1
            ).otherwise(0)
        ).alias("successful_payment_count")
    )
)

# 3. Identify duplicate transaction references
duplicate_references = (
    payments
    .filter(F.col("transaction_reference").isNotNull())
    .groupBy("transaction_reference")
    .count()
    .filter(F.col("count") > 1)
    .select("transaction_reference")
)

duplicate_payments = (
    payments
    .join(duplicate_references, "transaction_reference", "inner")
    .groupBy("claim_id")
    .agg(
        F.count("*").alias("duplicate_transaction_count")
    )
)

# 4. Latest recorded status for each claim
status_window = Window.partitionBy("claim_id").orderBy(
    F.col("effective_timestamp").desc(),
    F.col("history_id").desc()
)

latest_status = (
    status_history
    .withColumn("_rn", F.row_number().over(status_window))
    .filter(F.col("_rn") == 1)
    .select(
        "claim_id",
        F.col("new_status").alias("latest_recorded_status"),
        F.col("effective_timestamp")
    )
)

print("All supporting DataFrames rebuilt successfully.")

# COMMAND ----------

# DBTITLE 1,Inspect supporting DataFrame schemas
print("Latest assessments:")
latest_assessments.printSchema()

print("Payment aggregates:")
payment_aggregates.printSchema()

print("Duplicate payments:")
duplicate_payments.printSchema()

print("Latest status:")
latest_status.printSchema()

# COMMAND ----------

# DBTITLE 1,Count supporting DataFrames
print("Claims:", claims.count())
print("Policies:", policies.count())
print("Customers:", customers.count())
print("Assessments:", latest_assessments.count())
print("Payment aggregates:", payment_aggregates.count())
print("Duplicate payment groups:", duplicate_payments.count())
print("Latest statuses:", latest_status.count())

# COMMAND ----------

# DBTITLE 1,Build claims_360 Gold table
from pyspark.sql import functions as F

c = claims.alias("c")
p = policies.alias("p")
cu = customers.alias("cu")

claims_360 = (
    c
    .join(p, F.col("c.policy_id") == F.col("p.policy_id"), "left")
    .join(cu, F.col("p.customer_id") == F.col("cu.customer_id"), "left")
    .join(latest_assessments, "claim_id", "left")
    .join(payment_aggregates, "claim_id", "left")
    .join(duplicate_payments, "claim_id", "left")
    .join(latest_status, "claim_id", "left")
    .select(
        F.col("c.claim_id"),
        F.col("c.claim_number"),
        F.col("c.policy_id"),
        F.col("p.customer_id"),
        F.col("cu.first_name"),
        F.col("cu.last_name"),
        F.col("c.claim_type"),
        F.col("c.incident_date"),
        F.col("c.claim_submission_date"),
        F.col("c.claim_amount"),
        F.col("c.claim_status"),
        F.col("approved_amount"),
        F.col("latest_assessed_amount"),
        F.col("assessment_status"),
        F.col("payment_count"),
        F.col("total_payment_amount"),
        F.col("successful_payment_amount"),
        F.col("successful_payment_count"),
        F.col("duplicate_transaction_count"),
        F.col("latest_recorded_status"),
        F.col("effective_timestamp"),
        F.col("c._ingestion_timestamp")
    )
    .fillna({
        "payment_count": 0,
        "total_payment_amount": 0,
        "successful_payment_amount": 0,
        "successful_payment_count": 0,
        "duplicate_transaction_count": 0
    })
    .withColumn(
        "settlement_days",
        F.datediff("claim_submission_date", "incident_date")
    )
    .withColumn(
        "payment_variance",
        F.col("successful_payment_amount") - F.col("approved_amount")
    )
)

claims_360.write.format("delta").mode("overwrite").saveAsTable(
    "workspace.gold.claims_360"
)

print("Claims 360 table created successfully!")

# COMMAND ----------

# DBTITLE 1,Build reconciliation, leakage, settlement and metrics tables

from pyspark.sql import functions as F

# 1. Payment reconciliation
payment_reconciliation = (
    claims_360
    .select(
        "claim_id",
        "claim_number",
        "claim_status",
        "approved_amount",
        "successful_payment_amount",
        "payment_variance",
        "successful_payment_count",
        "duplicate_transaction_count"
    )
    .withColumn(
        "reconciliation_status",
        F.when(F.col("approved_amount").isNull(), "MISSING_APPROVAL")
         .when(F.col("payment_variance") > 0, "OVERPAID")
         .when(F.col("payment_variance") < 0, "UNDERPAID")
         .otherwise("RECONCILED")
    )
)

payment_reconciliation.write.format("delta").mode("overwrite").saveAsTable(
    "workspace.gold.payment_reconciliation"
)


# 2. Potential claim leakage
claim_leakage = (
    payment_reconciliation
    .filter(
        (F.col("reconciliation_status") == "OVERPAID") |
        (F.col("reconciliation_status") == "MISSING_APPROVAL") |
        (F.col("duplicate_transaction_count") > 0)
    )
    .withColumn(
        "potential_overpayment",
        F.greatest(F.coalesce(F.col("payment_variance"), F.lit(0)), F.lit(0))
    )
    .withColumn(
        "risk_reason",
        F.concat_ws(
            " | ",
            F.when(F.col("reconciliation_status") == "OVERPAID",
                   F.lit("PAYMENT_EXCEEDS_APPROVAL")),
            F.when(F.col("reconciliation_status") == "MISSING_APPROVAL",
                   F.lit("APPROVAL_MISSING")),
            F.when(F.col("duplicate_transaction_count") > 0,
                   F.lit("DUPLICATE_TRANSACTION_REFERENCE"))
        )
    )
)

claim_leakage.write.format("delta").mode("overwrite").saveAsTable(
    "workspace.gold.claim_leakage"
)


# 3. Find actual settlement events from status history
settlement_events = (
    status_history
    .filter(F.upper(F.trim(F.col("new_status"))) == "SETTLED")
    .groupBy("claim_id")
    .agg(
        F.min("effective_timestamp").alias("settled_at")
    )
)

settlement_analytics = (
    claims_360
    .join(settlement_events, "claim_id", "left")
    .withColumn(
        "submission_to_settlement_days",
        F.when(
            F.col("settled_at").isNotNull(),
            F.datediff(
                F.to_date("settled_at"),
                F.col("claim_submission_date")
            )
        )
    )
    .select(
        "claim_id",
        "claim_number",
        "claim_type",
        "claim_status",
        "claim_submission_date",
        "settled_at",
        "submission_to_settlement_days",
        "claim_amount",
        "approved_amount",
        "successful_payment_amount"
    )
)

settlement_analytics.write.format("delta").mode("overwrite").saveAsTable(
    "workspace.gold.settlement_analytics"
)


# 4. Claim status metrics
claim_status_metrics = (
    claims_360
    .groupBy("claim_status", "latest_recorded_status")
    .agg(
        F.countDistinct("claim_id").alias("claim_count"),
        F.sum("claim_amount").alias("total_claim_amount"),
        F.sum("approved_amount").alias("total_approved_amount"),
        F.sum("successful_payment_amount").alias("total_paid_amount"),
        F.avg("settlement_days").alias("avg_incident_to_submission_days")
    )
)

claim_status_metrics.write.format("delta").mode("overwrite").saveAsTable(
    "workspace.gold.claim_status_metrics"
)

print("All five Gold datasets are now created.")

# COMMAND ----------

# DBTITLE 1,List Gold tables
# MAGIC %sql SHOW TABLES IN workspace.gold;

# COMMAND ----------

# DBTITLE 1,Review overpaid and underpaid claims
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.gold.payment_reconciliation
# MAGIC WHERE reconciliation_status IN ('OVERPAID', 'UNDERPAID');

# COMMAND ----------

# DBTITLE 1,Summarize claim leakage by risk reason
# MAGIC %sql
# MAGIC SELECT
# MAGIC     risk_reason,
# MAGIC     COUNT(*) AS flagged_claims,
# MAGIC     SUM(potential_overpayment) AS potential_overpayment
# MAGIC FROM workspace.gold.claim_leakage
# MAGIC GROUP BY risk_reason;

# COMMAND ----------

# DBTITLE 1,Validation header
# MAGIC %md
# MAGIC ## Validation & quality reports
# MAGIC
# MAGIC Reconciles Bronze → Silver row counts, checks referential integrity and business rules, and persists the reconciliation and data-quality reports to Gold.

# COMMAND ----------

# DBTITLE 1,Run end-to-end validation and persist reports

from pyspark.sql import functions as F

# Tables to validate
tables = [
    "customers",
    "policies",
    "claims",
    "claim_assessments",
    "claim_payments",
    "claim_status_history"
]

results = []

# 1. Bronze-to-Silver reconciliation
for table in tables:
    bronze_count = spark.table(
        f"workspace.bronze.{table}"
    ).count()

    silver_count = spark.table(
        f"workspace.silver.{table}"
    ).count()

    quarantine_count = spark.table(
        f"workspace.quarantine.{table}"
    ).count()

    results.append((
        table,
        bronze_count,
        silver_count,
        quarantine_count,
        bronze_count == silver_count + quarantine_count
    ))

reconciliation_df = spark.createDataFrame(
    results,
    [
        "table_name",
        "bronze_count",
        "silver_count",
        "quarantine_count",
        "reconciliation_passed"
    ]
)

display(reconciliation_df)

# 2. Referential integrity checks
claims = spark.table("workspace.silver.claims")
policies = spark.table("workspace.silver.policies")
customers = spark.table("workspace.silver.customers")

orphan_claims = (
    claims.alias("c")
    .join(
        policies.alias("p"),
        F.col("c.policy_id") == F.col("p.policy_id"),
        "left_anti"
    )
)

orphan_policies = (
    policies.alias("p")
    .join(
        customers.alias("c"),
        F.col("p.customer_id") == F.col("c.customer_id"),
        "left_anti"
    )
)

# 3. Business validation
invalid_claim_amounts = claims.filter(
    F.col("claim_amount").isNull() |
    (F.col("claim_amount") <= 0)
)

invalid_policy_dates = policies.filter(
    F.col("policy_start_date").isNull() |
    F.col("policy_end_date").isNull() |
    (F.col("policy_end_date") < F.col("policy_start_date"))
)

# 4. Gold anomaly results
overpaid_claims = (
    spark.table("workspace.gold.payment_reconciliation")
    .filter(F.col("reconciliation_status") == "OVERPAID")
)

duplicate_payment_flags = (
    spark.table("workspace.gold.payment_reconciliation")
    .filter(F.col("duplicate_transaction_count") > 0)
)

# 5. Consolidated quality report
quality_results = [
    ("Orphan claims", orphan_claims.count()),
    ("Orphan policies", orphan_policies.count()),
    ("Invalid claim amounts", invalid_claim_amounts.count()),
    ("Invalid policy dates", invalid_policy_dates.count()),
    ("Overpaid claims", overpaid_claims.count()),
    ("Claims with duplicate payment references", duplicate_payment_flags.count())
]

quality_report = spark.createDataFrame(
    quality_results,
    ["quality_check", "failed_records"]
)

display(quality_report)

# Persist validation reports
(
    reconciliation_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("workspace.gold.reconciliation_report")
)

(
    quality_report.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("workspace.gold.data_quality_report")
)

print("End-to-end validation completed.")

# COMMAND ----------

# DBTITLE 1,DQ executive views header
# MAGIC %md
# MAGIC ## DQ executive views

# COMMAND ----------

# DBTITLE 1,Create dq_executive_summary view
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW workspace.gold.dq_executive_summary AS
# MAGIC SELECT
# MAGIC     rule_id,
# MAGIC     entity,
# MAGIC     severity,
# MAGIC     COUNT(*) AS total_findings,
# MAGIC     COUNT(DISTINCT record_key) AS affected_records
# MAGIC FROM workspace.quarantine.dq_results
# MAGIC GROUP BY
# MAGIC     rule_id,
# MAGIC     entity,
# MAGIC     severity;

# COMMAND ----------

# DBTITLE 1,Review DQ executive summary
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.gold.dq_executive_summary
# MAGIC ORDER BY
# MAGIC     CASE severity
# MAGIC         WHEN 'CRITICAL' THEN 1
# MAGIC         WHEN 'HIGH' THEN 2
# MAGIC         WHEN 'MEDIUM' THEN 3
# MAGIC         ELSE 4
# MAGIC     END,
# MAGIC     rule_id;

# COMMAND ----------

# DBTITLE 1,Create leakage_investigation_queue view
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW workspace.gold.leakage_investigation_queue AS
# MAGIC SELECT
# MAGIC     rule_id,
# MAGIC     entity,
# MAGIC     record_key,
# MAGIC     severity,
# MAGIC     details,
# MAGIC     detected_at,
# MAGIC     CASE
# MAGIC         WHEN severity = 'CRITICAL' THEN 'IMMEDIATE_REVIEW'
# MAGIC         WHEN severity = 'HIGH' THEN 'PRIORITY_REVIEW'
# MAGIC         WHEN severity = 'MEDIUM' THEN 'STANDARD_REVIEW'
# MAGIC         ELSE 'LOW_PRIORITY'
# MAGIC     END AS investigation_priority
# MAGIC FROM workspace.quarantine.dq_results;

# COMMAND ----------

# DBTITLE 1,Review leakage investigation queue
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.gold.leakage_investigation_queue
# MAGIC ORDER BY
# MAGIC     CASE investigation_priority
# MAGIC         WHEN 'IMMEDIATE_REVIEW' THEN 1
# MAGIC         WHEN 'PRIORITY_REVIEW' THEN 2
# MAGIC         WHEN 'STANDARD_REVIEW' THEN 3
# MAGIC         ELSE 4
# MAGIC     END,
# MAGIC     detected_at DESC;

# COMMAND ----------

# DBTITLE 1,Create overpayment_investigation view
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW workspace.gold.overpayment_investigation AS
# MAGIC
# MAGIC WITH latest_assessment AS (
# MAGIC     SELECT
# MAGIC         claim_id,
# MAGIC         approved_amount,
# MAGIC         assessment_id,
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             PARTITION BY claim_id
# MAGIC             ORDER BY assessment_date DESC, assessment_id DESC
# MAGIC         ) AS rn
# MAGIC     FROM workspace.silver.claim_assessments
# MAGIC ),
# MAGIC
# MAGIC payment_summary AS (
# MAGIC     SELECT
# MAGIC         claim_id,
# MAGIC         SUM(
# MAGIC             CASE
# MAGIC                 WHEN LOWER(TRIM(payment_status))
# MAGIC                     IN ('success', 'completed', 'paid', 'settled')
# MAGIC                 THEN payment_amount
# MAGIC                 ELSE 0
# MAGIC             END
# MAGIC         ) AS total_successful_payment,
# MAGIC         COUNT(
# MAGIC             CASE
# MAGIC                 WHEN LOWER(TRIM(payment_status))
# MAGIC                     IN ('success', 'completed', 'paid', 'settled')
# MAGIC                 THEN 1
# MAGIC             END
# MAGIC         ) AS successful_payment_count
# MAGIC     FROM workspace.silver.claim_payments
# MAGIC     GROUP BY claim_id
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     c.claim_id,
# MAGIC     c.claim_number,
# MAGIC     c.claim_status,
# MAGIC     la.assessment_id,
# MAGIC     la.approved_amount,
# MAGIC     COALESCE(ps.total_successful_payment, 0)
# MAGIC         AS total_successful_payment,
# MAGIC     COALESCE(ps.successful_payment_count, 0)
# MAGIC         AS successful_payment_count,
# MAGIC
# MAGIC     COALESCE(ps.total_successful_payment, 0)
# MAGIC         - la.approved_amount AS potential_overpayment,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN la.approved_amount IS NULL
# MAGIC             THEN 'MISSING_APPROVAL'
# MAGIC         WHEN COALESCE(ps.total_successful_payment, 0)
# MAGIC             > la.approved_amount
# MAGIC             THEN 'POTENTIAL_OVERPAYMENT'
# MAGIC         ELSE 'NO_OVERPAYMENT_DETECTED'
# MAGIC     END AS investigation_status
# MAGIC
# MAGIC FROM workspace.silver.claims c
# MAGIC
# MAGIC LEFT JOIN latest_assessment la
# MAGIC     ON c.claim_id = la.claim_id
# MAGIC     AND la.rn = 1
# MAGIC
# MAGIC LEFT JOIN payment_summary ps
# MAGIC     ON c.claim_id = ps.claim_id;

# COMMAND ----------

# DBTITLE 1,Review overpayment investigation
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.gold.overpayment_investigation
# MAGIC WHERE investigation_status IN (
# MAGIC     'POTENTIAL_OVERPAYMENT',
# MAGIC     'MISSING_APPROVAL'
# MAGIC )
# MAGIC ORDER BY potential_overpayment DESC;

# COMMAND ----------

# DBTITLE 1,Create leakage_financial_summary view
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW workspace.gold.leakage_financial_summary AS
# MAGIC SELECT
# MAGIC     investigation_status,
# MAGIC     COUNT(*) AS affected_claims,
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN potential_overpayment > 0
# MAGIC             THEN potential_overpayment
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS total_potential_overpayment
# MAGIC FROM workspace.gold.overpayment_investigation
# MAGIC GROUP BY investigation_status;

# COMMAND ----------

# DBTITLE 1,Review leakage financial summary
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.gold.leakage_financial_summary;

# COMMAND ----------

# DBTITLE 1,DQ history header
# MAGIC %md
# MAGIC ## DQ run history & monitoring

# COMMAND ----------

# DBTITLE 1,Create DQ history tables
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.gold.dq_findings_history (
# MAGIC     dq_run_id STRING,
# MAGIC     rule_id STRING,
# MAGIC     entity STRING,
# MAGIC     record_key STRING,
# MAGIC     severity STRING,
# MAGIC     details STRING,
# MAGIC     detected_at TIMESTAMP,
# MAGIC     archived_at TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS workspace.gold.dq_run_history (
# MAGIC     dq_run_id STRING,
# MAGIC     run_started_at TIMESTAMP,
# MAGIC     run_completed_at TIMESTAMP,
# MAGIC     total_findings BIGINT,
# MAGIC     critical_findings BIGINT,
# MAGIC     high_findings BIGINT,
# MAGIC     medium_findings BIGINT,
# MAGIC     run_status STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# DBTITLE 1,Define DQ archive function
import uuid
from pyspark.sql import functions as F

def archive_dq_execution():

    dq_run_id = str(uuid.uuid4())

    print(f"Starting DQ audit: {dq_run_id}")

    # Load the latest DQ findings
    findings = spark.table(
        "workspace.quarantine.dq_results"
    )

    # Add execution metadata
    archived_findings = (
        findings
        .withColumn("dq_run_id", F.lit(dq_run_id))
        .withColumn("archived_at", F.current_timestamp())
        .select(
            "dq_run_id",
            "rule_id",
            "entity",
            "record_key",
            "severity",
            "details",
            "detected_at",
            "archived_at"
        )
    )

    total = archived_findings.count()

    critical = archived_findings.filter(
        F.col("severity") == "CRITICAL"
    ).count()

    high = archived_findings.filter(
        F.col("severity") == "HIGH"
    ).count()

    medium = archived_findings.filter(
        F.col("severity") == "MEDIUM"
    ).count()

    # Archive findings
    archived_findings.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable("workspace.gold.dq_findings_history")

    # Create execution summary
    run_summary = spark.createDataFrame(
        [(
            dq_run_id,
            None,
            None,
            total,
            critical,
            high,
            medium,
            "SUCCESS"
        )],
        """
        dq_run_id STRING,
        run_started_at TIMESTAMP,
        run_completed_at TIMESTAMP,
        total_findings BIGINT,
        critical_findings BIGINT,
        high_findings BIGINT,
        medium_findings BIGINT,
        run_status STRING
        """
    )

    run_summary = (
        run_summary
        .withColumn("run_started_at", F.current_timestamp())
        .withColumn("run_completed_at", F.current_timestamp())
    )

    run_summary.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable("workspace.gold.dq_run_history")

    print("DQ audit archived successfully")
    print(f"Total findings: {total}")
    print(f"Critical: {critical}")
    print(f"High: {high}")
    print(f"Medium: {medium}")

    return dq_run_id

# COMMAND ----------

# DBTITLE 1,Run DQ archive
dq_run_id = archive_dq_execution()

# COMMAND ----------

# DBTITLE 1,Create dq_monitoring_dashboard view
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW workspace.gold.dq_monitoring_dashboard AS
# MAGIC SELECT
# MAGIC     DATE(archived_at) AS execution_date,
# MAGIC     severity,
# MAGIC     rule_id,
# MAGIC     COUNT(*) AS total_findings,
# MAGIC     COUNT(DISTINCT record_key) AS affected_records
# MAGIC FROM workspace.gold.dq_findings_history
# MAGIC GROUP BY
# MAGIC     DATE(archived_at),
# MAGIC     severity,
# MAGIC     rule_id;

# COMMAND ----------

# DBTITLE 1,Review DQ monitoring dashboard
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.gold.dq_monitoring_dashboard
# MAGIC ORDER BY execution_date DESC, severity, rule_id;

# COMMAND ----------

# DBTITLE 1,Create ingestion_monitoring view
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW workspace.gold.ingestion_monitoring AS
# MAGIC SELECT
# MAGIC     table_name,
# MAGIC     COUNT(*) AS batches_processed,
# MAGIC     SUM(rows_read) AS total_rows_read,
# MAGIC     MAX(processed_at) AS last_successful_processing
# MAGIC FROM workspace.bronze.processed_batches
# MAGIC WHERE processing_status = 'SUCCESS'
# MAGIC GROUP BY table_name;

# COMMAND ----------

# DBTITLE 1,Review ingestion monitoring
# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.gold.ingestion_monitoring
# MAGIC ORDER BY table_name;

# COMMAND ----------

# DBTITLE 1,Review key operational metrics
# MAGIC %sql
# MAGIC SELECT
# MAGIC     'DQ_EXECUTIONS' AS metric,
# MAGIC     COUNT(*) AS metric_value
# MAGIC FROM workspace.gold.dq_run_history
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'TOTAL_DQ_FINDINGS',
# MAGIC     COALESCE(SUM(total_findings), 0)
# MAGIC FROM workspace.gold.dq_run_history
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'CRITICAL_FINDINGS',
# MAGIC     COALESCE(SUM(critical_findings), 0)
# MAGIC FROM workspace.gold.dq_run_history
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'SUCCESSFUL_INGESTION_BATCHES',
# MAGIC     COUNT(*)
# MAGIC FROM workspace.bronze.processed_batches
# MAGIC WHERE processing_status = 'SUCCESS';