# 🌱 Seed2Snow — PostgreSQL → PySpark → Snowflake ETL, orchestrated by Apache Airflow

An end-to-end batch data pipeline that extracts garden-shop sales data from **PostgreSQL**, cleans and transforms it with **PySpark**, and loads analytics-ready tables into **Snowflake** — scheduled and monitored with **Apache Airflow**.

> From the "seed" (raw transactional data) to the "snow" (a cloud data warehouse).

---

## 📌 Overview

| Layer | Tool | Role |
|---|---|---|
| Source | PostgreSQL 18 | OLTP database holding the raw garden-shop tables |
| Processing | PySpark (JDBC) | Cleaning, joining, and aggregating the data |
| Orchestration | Apache Airflow (WSL Ubuntu) | Daily scheduling, task dependencies, retries, logs |
| Warehouse | Snowflake | Analytics-ready tables for reporting |

---

## 🏗️ Architecture

```mermaid
flowchart LR
    A[CSV files] -->|pgAdmin import| B[(PostgreSQL<br/>new_db)]
    B -->|JDBC read| C[PySpark<br/>clean_order_lines]
    C --> D[PySpark<br/>build_category_revenue]
    D -->|write back| B
    D -->|load| E[(Snowflake)]
    F[Apache Airflow DAG<br/>@daily] -.orchestrates.-> C
    F -.orchestrates.-> D
    F -.orchestrates.-> G[load_to_snowflake]
    G --> E
```

**Airflow task flow**

```
clean_order_lines  >>  build_category_revenue  >>  load_to_snowflake
```

---

## 🗂️ Dataset

A garden-shop retail dataset with six related tables:

| Table | Description |
|---|---|
| `customers` | Customer details |
| `orders` | Order headers (customer, date, status) |
| `order_items` | Line items per order (product, quantity, price) |
| `products` | Product catalogue |
| `categories` | Product categories |
| `suppliers` | Supplier details |

---

## ⚙️ Pipeline Steps

1. **Extract** — PySpark reads the source tables from PostgreSQL over JDBC.
2. **Clean** (`pg_clean.py`) — handles nulls, removes duplicates, fixes data types, and joins orders with order items into clean order lines.
3. **Transform** (`pg_revenue.py`) — joins order lines with products and categories and aggregates revenue per category into `category_revenue`.
4. **Load** (`load_snowflake.py`) — writes `category_revenue` into a Snowflake table for analytics.
5. **Orchestrate** — the Airflow DAG `pg_spark_etl` runs the steps daily, in order, with logs and retries.

---

## 📁 Project Structure

```
seed2snow/
├── dags/
│   └── pg_spark_etl.py          # Airflow DAG definition
├── scripts/
│   ├── pg_clean.py              # Extract + clean (PySpark)
│   ├── pg_revenue.py            # Transform: category revenue (PySpark)
│   └── load_snowflake.py        # Load results into Snowflake
├── sql/
│   ├── postgres_schema.sql      # Source table DDL
│   └── snowflake_setup.sql      # Warehouse, database, schema, target table
├── data/
│   └── raw/                     # Source CSV files
├── .env.example                 # Environment variable template
├── requirements.txt
└── README.md
```

---

## 🚀 Getting Started

### Prerequisites
- PostgreSQL 18 + pgAdmin 4
- Python 3.10+, Java 11+ (for Spark)
- Apache Airflow 2.x (running in WSL Ubuntu)
- A Snowflake account

### 1. Clone and install
```bash
git clone https://github.com/MujahidGhouseMohamed/seed2snow.git
cd seed2snow
python -m venv airflow_venv && source airflow_venv/bin/activate
pip install -r requirements.txt
```

### 2. Load the source data
Create the database `new_db` in PostgreSQL, run `sql/postgres_schema.sql`, then import the CSVs from `data/raw/` (pgAdmin → Import/Export).

### 3. Configure credentials
Copy `.env.example` to `.env` and fill in your values:
```env
PG_HOST=localhost
PG_PORT=5433
PG_DB=new_db
PG_USER=your_user
PG_PWD=your_password

SNOWFLAKE_ACCOUNT=your_account_identifier
SNOWFLAKE_USER=your_user
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=SEED2SNOW_DB
SNOWFLAKE_SCHEMA=ANALYTICS
```
> ⚠️ Never commit `.env` — it is listed in `.gitignore`.

### 4. Set up Snowflake
Run `sql/snowflake_setup.sql` in a Snowsight worksheet.

### 5. Run the pipeline
```bash
cp dags/pg_spark_etl.py ~/airflow/dags/
cp scripts/*.py ~/airflow/scripts/
airflow standalone
```
Open the Airflow UI at `http://localhost:8080`, enable **`pg_spark_etl`**, and trigger it.

---

## 📊 Output

`category_revenue` — total revenue per product category, available in both PostgreSQL and Snowflake:

| category_name | total_orders | total_quantity | total_revenue |
|---|---|---|---|
| … | … | … | … |

---

## 🧠 Skills Demonstrated

- Building ETL pipelines with **PySpark** and **JDBC**
- SQL joins, aggregations, and data cleaning at scale
- Workflow orchestration with **Airflow** (DAGs, dependencies, scheduling)
- Loading data into a cloud warehouse (**Snowflake**)
- Secure configuration with environment variables
- Cross-environment setup (Windows PostgreSQL ↔ WSL Airflow)

---

## 🔮 Future Improvements

- Star schema in Snowflake (`fact_sales` + dimension tables)
- Incremental loads instead of full refreshes
- Data quality checks (e.g. Great Expectations) as an Airflow task
- Dashboard on top of Snowflake (Power BI / Streamlit)
- Dockerize the whole stack

---

## 👤 Author

**Mujahid Ghouse Mohamed** — B.Tech AI & Data Science · Aspiring Data Engineer
GitHub: [@MujahidGhouseMohamed](https://github.com/MujahidGhouseMohamed)
