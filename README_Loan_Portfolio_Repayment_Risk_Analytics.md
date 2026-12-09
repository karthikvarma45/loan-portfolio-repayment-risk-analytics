# Loan Portfolio & Repayment Risk Analytics

An end-to-end banking data engineering and analytics project built with
**Databricks**, **PySpark**, **Auto Loader**, **Delta Lake**, **Lakeflow
Spark Declarative Pipelines**, **Unity Catalog**, **Databricks
Workflows**, and **AI/BI Dashboards**.

The project transforms raw customer, loan, repayment, and collection
data into validated, business-ready analytical datasets using the
**Medallion Architecture (Bronze → Silver → Gold)**.

------------------------------------------------------------------------

## Table of Contents

1.  [Business Problem](#business-problem)
2.  [Project Objectives](#project-objectives)
3.  [Technology Stack](#technology-stack)
4.  [Architecture Tree Maps](#architecture-tree-maps)
5.  [Databricks Environment](#databricks-environment)
6.  [Source Data](#source-data)
7.  [Workspace Structure](#workspace-structure)
8.  [Bronze Layer](#bronze-layer)
9.  [Silver Layer](#silver-layer)
10. [Gold Layer](#gold-layer)
11. [Pipeline and Workflow
    Orchestration](#pipeline-and-workflow-orchestration)
12. [SQL Validation and
    Reconciliation](#sql-validation-and-reconciliation)
13. [AI/BI Dashboard](#aibi-dashboard)
14. [End-to-End Testing](#end-to-end-testing)
15. [Key Metrics](#key-metrics)
16. [Execution Steps](#execution-steps)
17. [Future Enhancements](#future-enhancements)

------------------------------------------------------------------------

## Business Problem

Banks generate data across customer onboarding, loan disbursement, EMI
repayment, and collection activities. Raw records alone do not provide
an easy way to monitor portfolio performance or repayment risk.

This project builds a data pipeline that helps answer questions such as:

-   How many valid loans are in the portfolio?
-   How much has been disbursed?
-   How much EMI is due versus collected?
-   What is the outstanding and overdue exposure?
-   How is overdue exposure distributed by aging bucket and credit band?
-   How are collection agents performing?

## Project Objectives

-   Ingest four banking datasets from a Databricks Volume.
-   Use Auto Loader (`cloudFiles`) for CSV ingestion.
-   Implement Bronze, Silver, and Gold layers.
-   Capture ingestion metadata.
-   Clean and validate records and separate valid and rejected data.
-   Create business-level Gold datasets.
-   Reconcile data using SQL.
-   Orchestrate pipeline execution with Databricks Workflows.
-   Present business metrics in an AI/BI Dashboard.

## Technology Stack

  Technology                             Purpose
  -------------------------------------- ------------------------------------------
  Databricks Free Edition                Data engineering and analytics workspace
  Unity Catalog                          Data organization and governance
  Databricks Volumes                     Source file landing zone
  Python / PySpark                       Data transformations
  Auto Loader (`cloudFiles`)             File ingestion
  Delta Lake                             Table storage
  Lakeflow Spark Declarative Pipelines   Managed ETL pipeline
  Databricks SQL                         Validation and analytics
  Databricks Workflows                   Job orchestration
  AI/BI Dashboards                       Business reporting

## Architecture Tree Maps

### 1. Complete project tree

``` text
LOAN PORTFOLIO & REPAYMENT RISK ANALYTICS
│
├── 1. UNITY CATALOG & DATA LANDING
│   ├── Catalog: banking
│   ├── Schema: banking_schema
│   ├── Volume: landing
│   └── Target schema: banking.default
│
├── 2. SOURCE DATA
│   ├── customers.csv
│   ├── loans.csv
│   ├── repayments.csv
│   └── collections.csv
│
├── 3. WORKSPACE PROJECT
│   └── Loan_Portfolio_Bronze_Silver_Gold/
│       ├── explorations/
│       │   └── 01_Source_Data_Exploration
│       ├── transformations/
│       │   ├── Bronze_loan_portfolio.py
│       │   ├── Silver_loan_portfolio.py
│       │   └── Gold_loan_portfolio.py
│       └── tests/
│
├── 4. BRONZE — RAW INGESTION
│   ├── bronze_customers       (610)
│   ├── bronze_loans           (685)
│   ├── bronze_repayments      (4,241)
│   └── bronze_collections     (507)
│
├── 5. SILVER — CLEANING & VALIDATION
│   ├── Customers
│   │   ├── Validated: 610
│   │   ├── Valid: 568
│   │   └── Rejected: 42
│   ├── Loans
│   │   ├── Validated: 685
│   │   ├── Valid: 640
│   │   └── Rejected: 45
│   ├── Repayments
│   │   ├── Validated: 4,241
│   │   ├── Valid: 4,162
│   │   └── Rejected: 79
│   └── Collections
│       ├── Validated: 507
│       ├── Valid: 479
│       └── Rejected: 28
│
├── 6. GOLD — BUSINESS ANALYTICS
│   ├── gold_portfolio_summary
│   ├── gold_repayment_performance
│   ├── gold_overdue_aging
│   └── gold_collection_performance
│
├── 7. ORCHESTRATION
│   ├── Lakeflow Pipeline
│   │   └── Loan_Portfolio_Bronze_Silver_Gold
│   └── Databricks Workflow
│       └── banking_analytics_workflow
│           └── run_loan_portfolio_pipeline
│
├── 8. VALIDATION
│   ├── Bronze record-count validation
│   ├── Silver valid/rejected reconciliation
│   └── Gold metric reconciliation
│
└── 9. CONSUMPTION — AI/BI DASHBOARD
    └── Loan Portfolio & Repayment Risk Analytics
        ├── Portfolio Overview
        ├── Repayment Performance
        └── Overdue Risk & Collections
```

### 2. Medallion architecture

``` text
Source CSV Files
      │
      ▼
Databricks Volume
/Volumes/banking/banking_schema/landing/
      │
      ▼
Auto Loader (cloudFiles)
      │
      ▼
┌────────────────────────────────┐
│ BRONZE                         │
│ Raw ingested records           │
│ Ingestion timestamp            │
│ Source file metadata           │
└────────────────────────────────┘
      │
      ▼
┌────────────────────────────────┐
│ SILVER                         │
│ Cleaning and standardization   │
│ Type conversion                │
│ Duplicate and business checks  │
└────────────────────────────────┘
      │
      ├──────────────► Rejected records
      │
      ▼
┌────────────────────────────────┐
│ GOLD                           │
│ Portfolio summary              │
│ Repayment performance          │
│ Overdue aging                  │
│ Collection performance         │
└────────────────────────────────┘
      │
      ▼
Databricks SQL and AI/BI Dashboard
```

### 3. Orchestration tree

``` text
banking_analytics_workflow
│
└── run_loan_portfolio_pipeline
    │
    └── ETL Pipeline task
        │
        └── Loan_Portfolio_Bronze_Silver_Gold
            ├── Bronze transformations
            ├── Silver transformations
            └── Gold transformations
```

## Databricks Environment

  ------------------------------------------------------------------------------------------------------------------
  Object                              Name / Path
  ----------------------------------- ------------------------------------------------------------------------------
  Catalog                             `banking`

  Landing schema                      `banking_schema`

  Landing volume                      `landing`

  Target schema                       `default`

  Landing path                        `/Volumes/banking/banking_schema/landing/`

  Workspace project folder            `/Workspace/Users/atikekarthik@gmail.com/Loan_Portfolio_Bronze_Silver_Gold/`
  ------------------------------------------------------------------------------------------------------------------

The landing schema and target schema are separate: source files are
stored in the `banking_schema` Volume, while the resulting tables are in
`banking.default`.

## Source Data

  File                Description                            Bronze rows
  ------------------- ------------------------------------ -------------
  `customers.csv`     Customer information                           610
  `loans.csv`         Loan accounts and disbursements                685
  `repayments.csv`    EMI and repayment records                    4,241
  `collections.csv`   Collection activities and outcomes             507
  **Total**                                                    **6,043**

Landing path:

``` text
/Volumes/banking/banking_schema/landing/
```

## Workspace Structure

``` text
Loan_Portfolio_Bronze_Silver_Gold/
│
├── explorations/
│   └── 01_Source_Data_Exploration
│
├── transformations/
│   ├── Bronze_loan_portfolio.py
│   ├── Silver_loan_portfolio.py
│   └── Gold_loan_portfolio.py
│
└── tests/
```

-   `01_Source_Data_Exploration`: source exploration, table previews,
    SQL validation, and reconciliation.
-   `Bronze_loan_portfolio.py`: Auto Loader ingestion and Bronze
    metadata.
-   `Silver_loan_portfolio.py`: cleaning, validation, and valid/rejected
    outputs.
-   `Gold_loan_portfolio.py`: business-level aggregations and
    materialized views.
-   `tests/`: project test assets.

## Bronze Layer

**Objective:** Ingest the source CSV files into Bronze tables while
preserving source metadata.

The Bronze implementation uses PySpark, `pyspark.pipelines`, streaming
DataFrames, Auto Loader (`cloudFiles`), CSV format, and
`pathGlobFilter`.

Metadata columns:

  Column                  Meaning
  ----------------------- --------------------------------
  `ingestion_timestamp`   Time the record was ingested
  `source_file_name`      Source path from file metadata

Bronze tables:

  Table                                         Rows
  -------------------------------------- -----------
  `banking.default.bronze_customers`             610
  `banking.default.bronze_loans`                 685
  `banking.default.bronze_repayments`          4,241
  `banking.default.bronze_collections`           507
  **Total**                                **6,043**

### Bronze code pattern

``` python
from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp

SOURCE_PATH = "/Volumes/banking/banking_schema/landing/"

def read_csv(file_name):
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("pathGlobFilter", file_name)
        .load(SOURCE_PATH)
    )

def add_bronze_metadata(df):
    return (
        df
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file_name", col("_metadata.file_path"))
    )

@dp.table(name="bronze_customers")
def bronze_customers():
    return add_bronze_metadata(read_csv("customers.csv"))

@dp.table(name="bronze_loans")
def bronze_loans():
    return add_bronze_metadata(read_csv("loans.csv"))

@dp.table(name="bronze_repayments")
def bronze_repayments():
    return add_bronze_metadata(read_csv("repayments.csv"))

@dp.table(name="bronze_collections")
def bronze_collections():
    return add_bronze_metadata(read_csv("collections.csv"))
```

## Silver Layer

**Objective:** Clean and standardize records, apply validation rules,
and retain rejected records for data quality review.

Reusable transformation functions cover:

-   Text cleaning
-   Safe date and timestamp conversion
-   Numeric conversion
-   Validation rules
-   Duplicate detection with window logic
-   Rejection metadata

Each entity produces three logical outputs:

``` text
Entity
├── Validated — records with validation results
├── Valid      — records passing validation
└── Rejected   — records failing validation with rejection details
```

Silver results:

  Dataset         Validated       Valid   Rejected
  ------------- ----------- ----------- ----------
  Customers             610         568         42
  Loans                 685         640         45
  Repayments          4,241       4,162         79
  Collections           507         479         28
  **Total**       **6,043**   **5,849**    **194**

Reconciliation:

``` text
5,849 valid + 194 rejected = 6,043 Bronze records
```

## Gold Layer

**Objective:** Create business-ready datasets from valid Silver records.

### 1. Portfolio Summary

Table: `banking.default.gold_portfolio_summary`

Dimensions: - Disbursement month - Branch ID and branch name - Loan type

Metrics: - `total_loans` - `total_disbursed_amount` -
`total_monthly_emi` - `avg_interest_rate` - `active_loans` -
`closed_loans` - `defaulted_loans`

Business use: portfolio size, disbursement trends, branch comparisons,
and loan-type analysis.

### 2. Repayment Performance

Table: `banking.default.gold_repayment_performance`

The transformation joins valid repayments with valid loans and
aggregates by due month, branch, and loan type.

Metrics include: - EMI count due - Total EMI amount due - Amount
collected - Outstanding amount - Repayment status counts - On-time
payment rate - Collection efficiency

Business use: compare repayment obligations with collections and monitor
outstanding amounts.

### 3. Overdue Aging

Table: `banking.default.gold_overdue_aging`

The transformation analyzes unpaid portions of `OVERDUE` and `PARTIAL`
repayments using report date `2026-06-30`.

Aging buckets: - `DPD_0_30` - `DPD_31_60` - `DPD_61_90` - `DPD_90_PLUS`

Credit bands: - `LOW`: below 600 - `MEDIUM`: 600--699 - `HIGH`: 700 and
above - `UNKNOWN`: unavailable or unknown

Business use: quantify overdue exposure and segment it by aging, branch,
loan type, and credit band.

### 4. Collection Performance

Table: `banking.default.gold_collection_performance`

Metrics include: - Total contacts - Loans contacted - Paid outcomes -
Promise-to-pay outcomes - No-response outcomes - Dispute outcomes -
Wrong-number outcomes - Resolution rate - Engagement rate

Business metric definitions:

``` text
Resolution Rate =
Paid Outcomes / Total Contacts × 100

Engagement Rate =
(Paid Outcomes + Promise-to-Pay Outcomes)
 / Total Contacts × 100
```

Business use: evaluate collection activity and outcomes by agent and
branch.

## Pipeline and Workflow Orchestration

### Lakeflow Pipeline

Pipeline name:

``` text
Loan_Portfolio_Bronze_Silver_Gold
```

  Setting           Value
  ----------------- --------------------
  Type              ETL
  Trigger mode      Triggered
  Compute           Serverless
  Default catalog   `banking`
  Default schema    `default`
  Source folder     `transformations/`

Pipeline ID:

``` text
49d5781c-e911-4f8b-88ac-c5ecb3c0ec2f
```

### Databricks Workflow

Workflow name:

``` text
banking_analytics_workflow
```

Configured task:

  Property    Value
  ----------- -------------------------------------
  Task        `run_loan_portfolio_pipeline`
  Task type   ETL Pipeline
  Pipeline    `Loan_Portfolio_Bronze_Silver_Gold`
  Test run    Successful

The workflow was manually triggered and a successful execution was
confirmed. Scheduling and notifications should be listed as future
configuration unless separately enabled and tested.

## SQL Validation and Reconciliation

SQL checks were run in the existing `01_Source_Data_Exploration`
notebook.

### Bronze counts

``` sql
SELECT 'Customers' AS dataset, COUNT(*) AS total_records
FROM banking.default.bronze_customers
UNION ALL
SELECT 'Loans', COUNT(*)
FROM banking.default.bronze_loans
UNION ALL
SELECT 'Repayments', COUNT(*)
FROM banking.default.bronze_repayments
UNION ALL
SELECT 'Collections', COUNT(*)
FROM banking.default.bronze_collections;
```

Expected counts: 610, 685, 4,241, and 507.

### Silver reconciliation

``` text
Bronze total:   6,043
Silver valid:   5,849
Silver rejected:  194
```

### Gold reference metrics

  Metric                       Reference value
  -------------------------- -----------------
  Valid loans                              640
  Total disbursed amount       ₹827,555,000.00
  Valid EMI records                      4,162
  Total EMI amount             ₹134,921,832.28
  Overdue amount                ₹18,093,456.01
  Valid collection records                 479

### Loan count and disbursement reconciliation

``` sql
SELECT
    (SELECT COUNT(*) FROM banking.default.silver_loans) AS silver_loans,
    (SELECT SUM(total_loans)
     FROM banking.default.gold_portfolio_summary) AS gold_loans,
    (SELECT SUM(loan_amount)
     FROM banking.default.silver_loans) AS silver_disbursed_amount,
    (SELECT SUM(total_disbursed_amount)
     FROM banking.default.gold_portfolio_summary) AS gold_disbursed_amount;
```

### EMI count and amount reconciliation

``` sql
SELECT
    (SELECT COUNT(*) FROM banking.default.silver_repayments) AS silver_emis,
    (SELECT SUM(emis_due)
     FROM banking.default.gold_repayment_performance) AS gold_emis,
    (SELECT SUM(emi_amount)
     FROM banking.default.silver_repayments) AS silver_emi_amount,
    (SELECT SUM(total_emi_due)
     FROM banking.default.gold_repayment_performance) AS gold_emi_amount;
```

### Overdue amount reconciliation

``` sql
SELECT
    (SELECT SUM(emi_amount - amount_paid)
     FROM banking.default.silver_repayments
     WHERE repayment_status IN ('OVERDUE', 'PARTIAL')) AS silver_overdue_amount,
    (SELECT SUM(overdue_amount)
     FROM banking.default.gold_overdue_aging) AS gold_overdue_amount;
```

### Collection count reconciliation

``` sql
SELECT
    (SELECT COUNT(*) FROM banking.default.silver_collections) AS silver_contacts,
    (SELECT SUM(total_contacts)
     FROM banking.default.gold_collection_performance) AS gold_contacts;
```

These are the reference queries and values used during project
validation. Re-run them against current outputs for a fresh test.

## AI/BI Dashboard

Dashboard draft name:

``` text
Loan Portfolio & Repayment Risk Analytics
```

The planned dashboard contains three pages.

### Page 1 --- Portfolio Overview

Source: `banking.default.gold_portfolio_summary`

KPI cards: - Total Loans - Total Disbursed Amount - Total Monthly EMI -
Active Loans - Closed Loans - Defaulted Loans - Weighted Average
Interest Rate

Charts: - Monthly Loan Disbursement Trend - Branch-wise Disbursed
Amount - Loan Type Distribution - Loan Status Distribution - Branch-wise
Loan Performance

### Page 2 --- Repayment Performance

Source: `banking.default.gold_repayment_performance`

KPI cards: - Total EMI Due - Total Amount Collected - Outstanding
Amount - On-Time Payment Rate - Collection Efficiency

Charts: - Monthly EMI Due vs Collected - Branch-wise Collection
Efficiency - Loan Type-wise Repayment Performance - Repayment Status
Distribution - Monthly Outstanding Trend

### Page 3 --- Overdue Risk & Collections

Sources: - `banking.default.gold_overdue_aging` -
`banking.default.gold_collection_performance`

KPI cards: - Total Overdue Amount - Total Overdue Loans - Loans Above 90
Days Past Due - Collection Resolution Rate - Collection Engagement Rate

Charts: - Overdue Amount by Aging Bucket - Branch-wise Overdue Amount -
Credit Band-wise Overdue Risk - Loan Type-wise Overdue Amount -
Collection Agent Performance - Collection Outcome Distribution

### Dashboard calculation rules

Gold datasets are pre-aggregated at their natural grain. Therefore:

-   Use `SUM()` for additive metrics such as counts and monetary totals.
-   Do not use a simple `AVG()` over pre-aggregated averages or
    percentages.
-   Recalculate weighted averages using the appropriate weight and
    denominator.
-   Calculate rates from their correct numerator and denominator where
    possible.
-   Apply filters only when the relevant dimension exists in the
    dataset.

The dashboard draft and dataset preparation were started. Confirm all
KPI cards, charts, filters, and pages in the workspace before marking
the dashboard fully complete.

## End-to-End Testing

Recommended end-to-end test sequence:

1.  Confirm all four source CSV files exist in the landing Volume.
2.  Run the Lakeflow pipeline.
3.  Verify Bronze record counts.
4.  Verify Silver valid and rejected counts.
5.  Run Gold reconciliation queries.
6.  Run the Databricks Workflow.
7.  Confirm successful job execution.
8.  Compare dashboard KPIs with SQL query results.
9.  Test dashboard filters.
10. Test incremental ingestion using a new source file.
11. Review pipeline and workflow run history.

  Test area                 Expected / reference
  ------------------------- --------------------------------
  Source files              4 CSV files
  Bronze                    6,043 records
  Silver valid              5,849 records
  Silver rejected           194 records
  Gold valid loans          640
  Gold disbursement         ₹827,555,000.00
  Gold EMI records          4,162
  Gold EMI amount           ₹134,921,832.28
  Gold overdue amount       ₹18,093,456.01
  Gold collection records   479
  Workflow                  Successful execution confirmed

Additional tests to perform: - Missing values - Duplicate records -
Invalid date and numeric values - New-file incremental ingestion -
Repeated pipeline execution - Dashboard filter behavior - KPI-to-SQL
reconciliation

## Key Metrics

  Metric                              Value
  -------------------------- --------------
  Raw records ingested                6,043
  Valid records                       5,849
  Rejected records                      194
  Valid loans                           640
  Total disbursed amount       ₹82.76 Crore
  Valid EMI records                   4,162
  Total EMI amount             ₹13.49 Crore
  Overdue amount                ₹1.81 Crore
  Valid collection records              479

## Execution Steps

1.  Upload the four CSV files to
    `/Volumes/banking/banking_schema/landing/`.
2.  Open the Lakeflow pipeline `Loan_Portfolio_Bronze_Silver_Gold`.
3.  Run the pipeline and monitor Bronze, Silver, and Gold execution.
4.  Open `01_Source_Data_Exploration`.
5.  Execute the SQL validation and reconciliation queries.
6.  Open Jobs & Pipelines.
7.  Run `banking_analytics_workflow`.
8.  Confirm the workflow run succeeds.
9.  Open the AI/BI Dashboard.
10. Validate datasets, KPI values, charts, and filters.

Workspace permissions, compute availability, and configuration can
affect execution.

## Future Enhancements

-   Automated data quality monitoring and alerts.
-   Incremental ingestion testing with new files.
-   Workflow failure notifications and scheduling.
-   Repeatable automated validation tests.
-   Pipeline observability and performance monitoring.
-   Query and transformation optimization.
-   Predictive modeling for default and delinquency risk.
-   Additional portfolio segmentation and business reporting.

------------------------------------------------------------------------

## Project Summary

This project demonstrates an end-to-end banking data engineering
workflow:

-   **Bronze:** ingest raw source data and retain metadata.
-   **Silver:** clean, standardize, validate, and separate rejected
    records.
-   **Gold:** create business-ready portfolio, repayment, overdue, and
    collection datasets.
-   **Orchestration:** execute the Lakeflow pipeline through Databricks
    Workflows.
-   **Analytics:** prepare an AI/BI Dashboard for business reporting.

**Suggested GitHub repository name:**
`loan-portfolio-repayment-risk-analytics`
