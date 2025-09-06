# 🍽️ Restaurant Data Pipeline

## 🚀 Project Overview
This project is a data engineering pipeline designed for ingesting, transforming, and loading restaurant and review data from two distinct sources into a target data warehouse.

## ✅ **Objective**: Build a scalable and fault-tolerant batch pipeline that:

> * Reads static nested JSON data (restaurants) and SQLite DB (reviews)
> * Performs data cleansing, normalization, and transformation
> * Loads curated data into a data warehouse (BigQuery in prod or local as Parquet)
> * Maintains ordering and integrity of continuous review data via checkpointing

---

## 🧱 Tech Stack
| Component      | Technology Used                          |
| -------------- | ---------------------------------------- |
| Programming    | Scala                                    |
| Engine         | Apache Spark                             |
| Data Source 1  | Nested JSON                              |
| Data Source 2  | SQLite                                   |
| Storage Target | Google BigQuery (prod) / Parquet (local) |
| Logging        | Spark Logging                            |
| Orchestration  | Spark-submit script (manual/cron)        |
| Checkpointing  | Custom file-based checkpointing          |

---

## 📥 Data Sources
 Source 1: Restaurants (Nested JSON)

* **Type**: Static JSON file
* **Location**: Local filesystem path or external bucket
* **Structure**: Nested JSON, flattened post-read
* **Transformation**:
  * Extract only required columns
  * Flatten nested fields

> Sample Schema:  |-- Abohar: struct (nullable = true)
                  |    |-- link: string (nullable = true)
                  |    |-- restaurants: map (nullable = true)
                  |    |    |-- key: string
                  |    |    |-- value: struct (valueContainsNull = true)
                  |    |    |    |-- name: string (nullable = true)
                  |    |    |    |-- rating: string (nullable = true)
                  |    |    |    |-- rating_count: string (nullable = true)
                  |    |    |    |-- cost: string (nullable = true)
                  |    |    |    |-- address: string (nullable = true)
                  |    |    |    |-- cuisine: string (nullable = true)
                  |    |    |    |-- lic_no: string (nullable = true)
                  |    |    |    |-- menu: map (nullable = true)
                  |    |    |    |    |-- key: string
                  |    |    |    |    |-- value: map (valueContainsNull = true)
                  |    |    |    |    |    |-- key: string
                  |    |    |    |    |    |-- value: struct (valueContainsNull = true)
                  |    |    |    |    |    |    |-- price: string (nullable = true)
                  |    |    |    |    |    |    |-- veg_or_non_veg: string (nullable = true)
                  |    |    |    |-- link: string (nullable = true)

---

 Source 2: Reviews (SQLite Database)

* **Type**: Continual batch data
* **Ingestion**: Read via batch jobs with checkpointing
* **Transformation**:

  * Deduplication using a primary key
  * Data normalization (timestamp parsing, currency formatting)
  * maintain ordering and checkpointing based on `timestamp`

> Schema: root
          |-- Id: integer (nullable = true)
          |-- ProductId: string (nullable = true)
          |-- UserId: string (nullable = true)
          |-- ProfileName: string (nullable = true)
          |-- HelpfulnessNumerator: integer (nullable = true)
          |-- HelpfulnessDenominator: integer (nullable = true)
          |-- Score: integer (nullable = true)
          |-- Time: integer (nullable = true)
          |-- Summary: string (nullable = true)
          |-- Text: string (nullable = true)


---
## 🔄 Data Transformation
Performed on both data sources:

* 🧹 **Cleaning**:
  * Null field handling
  * Lowercasing field names
  * Removing duplicates based on unique key

* 🧼 **Normalization**:
  * Standardizing date/time formats (`string` → `timestamp`)
  * Converting cost fields (`string` → `double`)
  * Appending fields to store currency symbols


---
## 🎯 Data Loading
* **Target**:
  * **Production**: Google BigQuery
  * **Local Dev/Test**: Parquet files (partitioned for restruant based on city)

* **Write Strategy**:
  * Restaurants: Full overwrite on each weekly run
  * Reviews: Append-only with checkpointing to preserve order and prevent duplication

* **schema
    Restaurants : root
                  |-- id: string (nullable = false)
                  |-- name: string (nullable = false)
                  |-- city: string (nullable = false)
                  |-- rating: string (nullable = false)
                  |-- rating_count: string (nullable = false)
                  |-- current_symbol: string (nullable = false)
                  |-- cost: double (nullable = false)
                  |-- cuisine: string (nullable = false)
                  |-- lic_no: string (nullable = false)
                  |-- link: string (nullable = false)
                  |-- address: string (nullable = false)

    Reviews : root
              |-- id: string (nullable = true)
              |-- product_id: string (nullable = true)
              |-- user_id: string (nullable = true)
              |-- profile_name: string (nullable = false)
              |-- helpfulness_numerator: integer (nullable = false)
              |-- helpfulness_denominator: integer (nullable = false)
              |-- score: integer (nullable = false)
              |-- time: timestamp (nullable = true)
              |-- summary: string (nullable = false)
              |-- text: string (nullable = false)



---
## 🔐 Data Integrity & Ordering
* **Race Condition Handling**:
  * File-based checkpointing for reviews
  * Track latest processed `timestamp` to resume ingestion from the correct point
* **Restaurants**: Overwritten entirely on each run (due to weekly batch updates)



---
## ⚙️ Performance Optimization
* Spark-specific optimizations:
  * **Partitioning** before write
  * **Adaptive Query Execution (AQE)** with `coalescePartitions`
  * **Dynamic Allocation** for cluster execution

* **Checkpointing + Lock Mechanism**:
  * File-based tracking of the max processed timestamp for continuous sources


> 🛑 No retry mechanism yet, but can be added at orchestration level (e.g., Airflow DAG retries)

---
## 📊 Logging & Monitoring

* Logging implemented via **Spark Logging**
* Exceptions are raised and handled where appropriate

---
## 📊 Performance Metrics
| Stage                        | Record Count | Time Taken (ms) | Time Taken (seconds) |
|-----------------------------|--------------|------------------|-----------------------|
| Reading & Flattening JSON   | 63           | 18,286           | 18.29                 |
| Reading Data from SQLite DB | 568,454      | 1,440            | 1.44                  |
| Writing Data to BigQuery    | N/A          | 25,583           | 25.58                 |
| **Total Pipeline Execution**| N/A          | 95,631           | 95.63                 |



---
🗂️ Project Structure
├── Data
│   ├── data.json
│   └── database.sqlite
├── output
│   ├── resturant
│   │   └── city=abohar
│   │       └── part-00000-xxxx.snappy.parquet
│   └── review
│       ├── _SUCCESS
│       └── part-00000-xxxx.snappy.parquet
├── script
│   └── spark_submit.sh
├── src
│   ├── main
│   │   └── scala
│   │       └── com
│   │           └── assignment
│   │               ├── DataPipelineMain.scala
│   │               ├── constants
│   │               │   └── ApplicationConstants.scala
│   │               ├── exception
│   │               │   └── UserExceptions.scala
│   │               ├── service
│   │               │   ├── PipelineService.scala
│   │               │   └── lockService.scala
│   │               └── utils
│   │                   └── ApplicationUtils.scala
│   └── test
│       └── scala
│           └── com
│               └── assignment
│                   └── test
│                       ├── Helpers.scala
│                       └── utils
│                           └── TestDataPipeLineKickStarter.scala
├── build.sbt
└── README.txt

📦 Explanation

Data/ — raw input data files (JSON & SQLite DB)
output/ — output folders for processed data saved in parquet format in local mode
script/ — spark_submit.sh - to run or schedule it to trigger spark job
src/main/scala/com/assignment/DataPipelineMain.scala - main entry point for the program
src/main/scala/com/assignment/service/PipelineService.scala - core ETL logic to execture the pipeline
src/main/scala/com/assignment/service/lockService.scala - to handle checkpointing and locking mechanism
src/main/scala/com/assignment/constants/ApplicationConstants.scala - constants used across the project
src/main/scala/com/assignment/exception/UserException - custom exception handling
src/main/scala/com/assignment/utils/ApplicationUtils.scala - utility functions (e.g., reading , writing and all other transformation )
src/test/resources/application.conf — configuration file for local run and testing
src/test/ — test resources and test code
README.txt — documentation
build.sbt — Scala build file


---
## 🛠️ Setup & Execution
### 🔧 Configuration

> A config file is required like we have here "/resources/application.conf" to specify:
- Source paths (JSON, SQLite)
- Destination paths (BQ dataset or local folder)
- Run type (dev, prod , local)


---
### ▶️ Manual Run
Use the existing `spark-submit` script available in the repo:

```bash
./script/spark_submit.sh --config /path/to/config.json
```
This script can be scheduled via cron or integrated into an orchestration tool like Airflow.



---
### 🧪 Local Testing
Run the local test driver directly:

```scala
scala/com/assignment/test/utils/TestDataPipeLineKickStarter.scala
```

This executes the full pipeline locally using test data and writes output as partitioned Parquet files.




---
## 📄 Assumptions

* Data ingestion is **batch-based**, not real-time
* Restaurant data is overwritten weekly; no historical tracking required
* Review data is ingested incrementally using checkpointing

