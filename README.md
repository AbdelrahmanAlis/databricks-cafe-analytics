# ☕ Cafe Sales Data Pipeline — Medallion Architecture on Databricks

A complete end-to-end data engineering project built on **Databricks** using the **Medallion Architecture** (Bronze → Silver → Gold). The raw cafe sales data is ingested, cleaned, enriched, and aggregated into analytical views, then visualized in a **Power BI** dashboard.

---

## 📁 Project Structure

```
data_bricks/
│
├── cafe_sales.csv           # Raw source data
├── sales_bronze.ipynb       # 🥉 Bronze Layer — Ingestion
├── sales_silver.ipynb       # 🥈 Silver Layer — Cleaning & Transformation
├── sales_gold.ipynb         # 🥇 Gold Layer — Aggregated Analytical Views
│
├── images/                  # Output screenshots from each layer
├── powerBI/
│   └── sales_dashboard.pbix # Power BI dashboard
└── README.md
```

---

## 🏗️ Architecture Overview

This project follows the **Medallion Architecture**, a data design pattern that organizes data into three progressive quality layers within the **Unity Catalog** namespace `cafe.sales`:

```
Raw CSV (cafe_sales.csv)
        │
        ▼
  🥉 BRONZE LAYER          ← Raw ingestion, saved as Delta table
  cafe.sales.bronze_sales
        │
        ▼
  🥈 SILVER LAYER          ← Cleaned, imputed & enriched Delta table
  cafe.sales.silver_sales
        │
        ▼
  🥇 GOLD LAYER            ← Business-ready analytical SQL views
  gold_product_performance
  gold_daily_sales_trends
  gold_payment_method_analysis
  gold_service_type_analysis
  gold_kpi_summary
        │
        ▼
  📊 POWER BI DASHBOARD    ← Interactive sales reporting
```

---

## 📄 Source Dataset — `cafe_sales.csv`

The raw dataset contains **cafe transaction records** with the following columns:

| Column | Description |
|---|---|
| `transaction_id` | Unique transaction identifier |
| `transaction_date` | Date of the transaction |
| `item` | Item purchased (e.g., Coffee, Cake) |
| `quantity` | Number of units purchased |
| `price_per_unit` | Price per single unit |
| `total_spent` | Total amount spent |
| `payment_method` | Payment method used |
| `location` | Service type / location (e.g., In-store, Takeaway) |

> **Data Quality Issues Present in the Raw File:**
> The dataset contained `"ERROR"`, `"UNKNOWN"`, and `"nan"` string values acting as dirty nulls, actual missing values across multiple columns, type mismatches (numbers stored as strings), and missing derived fields like day name / weekend flag. All of these are addressed in the Silver layer.

---

## 🥉 Bronze Layer — `sales_bronze.ipynb`

**Purpose:** Ingest the raw CSV from the Databricks Volume and persist it as a Delta table with no transformations — preserving the source data exactly as-is.

### Steps Performed

1. **Import Libraries** — PySpark SQL functions and types.
2. **Load CSV** — Read `cafe_sales.csv` from the Unity Catalog volume `/Volumes/cafe/sales/cafe_sales/` with header and schema inference.
3. **Display Raw Data** — Inspect the first records and descriptive statistics.
4. **Normalize Column Names** — Convert all column names to lowercase with underscores (e.g., `Transaction Date` → `transaction_date`).
5. **Write to Delta Table** — Save as `cafe.sales.bronze_sales` in overwrite mode.
6. **Verify** — Query the table via `%sql` to confirm successful write.

### Output

- **Delta Table:** `cafe.sales.bronze_sales`
- Raw data preserved with standardized column names

### 📸 Bronze Layer Output

![Bronze Sales Sample](images/broze_sales_sample.png)

---

## 🥈 Silver Layer — `sales_silver.ipynb`

**Purpose:** Apply comprehensive data cleaning, null imputation, type casting, and feature engineering to produce a trusted, analysis-ready Delta table.

### Steps Performed

#### 1. Load Bronze Table
```python
df = spark.read.table('cafe.sales.bronze_sales')
```

#### 2. Explore Data Quality
- Iterate over all columns (excluding `transaction_id`) and print all distinct values to identify dirty entries.

#### 3. Replace Bad Values with `NULL`
- Cast all columns to string and replace `"ERROR"`, `"UNKNOWN"`, and `"nan"` string literals with proper `None` (null).

#### 4. Drop Fully Null Rows
- Drop any row where **both** `item` and `price_per_unit` are null — rows with no recoverable data.

#### 5. Build Item ↔ Price Lookup Dictionary
- From rows that have **both** item and price, build a bidirectional mapping dictionary.
- Filter to only **unique** mappings (items with a single unambiguous price, and prices with a single unambiguous item) to avoid incorrect imputation.

#### 6. Impute Missing `price_per_unit`
- Use the item → price dictionary to fill missing prices based on the known item name.

#### 7. Impute Missing `item`
- Use the price → item dictionary to fill missing item names based on the known price.

#### 8. Cast Data Types
```python
quantity        → IntegerType
price_per_unit  → DoubleType
total_spent     → DoubleType
transaction_date → DateType
```

#### 9. Impute Missing `total_spent`
```python
total_spent = price_per_unit * quantity  # where null
```

#### 10. Impute Missing `quantity`
```python
quantity = total_spent / price_per_unit  # where null and price != 0
```

#### 11. Normalize String Columns
- Apply `lower()` + `trim()` to `item`, `location`, and `payment_method` for consistent casing.

#### 12. Feature Engineering
- **`day_name`** — Day of the week derived from `transaction_date` (e.g., Monday, Friday).
- **`is_weekend`** — Categorical flag: `"Weekend"` or `"Weekday"` based on day of week.

#### 13. Write to Delta Table
```python
df.write.format('delta').mode("overwrite").saveAsTable('cafe.sales.silver_sales')
```

### Output

- **Delta Table:** `cafe.sales.silver_sales`
- Clean, typed, imputed, and enriched data ready for analytics

### 📸 Silver Layer Outputs

![Silver Data Sample 1](images/silver_data_sample1.png)
![Silver Data Sample 2](images/silver_data_sample2.png)

---

## 🥇 Gold Layer — `sales_gold.ipynb`

**Purpose:** Create business-ready **SQL Views** on top of the Silver table for reporting and dashboarding. All transformations in this layer are expressed in pure SQL.

### Views Created

#### 1. `gold_product_performance`
> Which items drive the most revenue and transactions?

```sql
CREATE OR REPLACE VIEW cafe.sales.gold_product_performance AS
SELECT
    item,
    SUM(quantity)     AS total_units_sold,
    COUNT(item)       AS transaction_count,
    SUM(total_spent)  AS total_revenue
FROM cafe.sales.silver_sales
GROUP BY item
ORDER BY total_revenue DESC;
```

#### 2. `gold_daily_sales_trends`
> How do sales vary across days of the week?

```sql
CREATE OR REPLACE VIEW cafe.sales.gold_daily_sales_trends AS
SELECT
    day_name,
    is_weekend,
    CASE
        WHEN day_name = 'Sunday'    THEN 1
        WHEN day_name = 'Monday'    THEN 2
        WHEN day_name = 'Tuesday'   THEN 3
        WHEN day_name = 'Wednesday' THEN 4
        WHEN day_name = 'Thursday'  THEN 5
        WHEN day_name = 'Friday'    THEN 6
        WHEN day_name = 'Saturday'  THEN 7
    END AS day_order,
    SUM(total_spent) AS total_spent
FROM cafe.sales.silver_sales
GROUP BY day_name, is_weekend
HAVING day_name IS NOT NULL;
```
*Includes a `day_order` field to enable correct chronological sorting in charts.*

#### 3. `gold_payment_method_analysis`
> What is the average spend per payment method?

```sql
CREATE OR REPLACE VIEW cafe.sales.gold_payment_method_analysis AS
SELECT payment_method, AVG(total_spent) AS total_spent
FROM cafe.sales.silver_sales
WHERE payment_method IS NOT NULL
GROUP BY payment_method
ORDER BY total_spent DESC;
```

#### 4. `gold_service_type_analysis`
> How do different service types (In-store, Takeaway, etc.) compare?

```sql
CREATE OR REPLACE VIEW cafe.sales.gold_service_type_analysis AS
SELECT
    location           AS service_type,
    COUNT(*)           AS total_orders,
    SUM(total_spent)   AS total_revenue,
    ROUND(AVG(total_spent), 2) AS avg_ticket_size
FROM cafe.sales.silver_sales
WHERE location IS NOT NULL
GROUP BY location;
```

#### 5. `gold_kpi_summary`
> Top-level business KPIs at a glance.

```sql
CREATE OR REPLACE VIEW cafe.sales.gold_kpi_summary AS
SELECT
    SUM(total_spent)                          AS total_revenue,
    COUNT(transaction_id)                     AS total_transactions,
    SUM(quantity)                             AS total_items_sold,
    (SUM(total_spent) / COUNT(transaction_id)) AS overall_avg_order_value
FROM cafe.sales.silver_sales;
```

### 📸 Gold Layer Outputs

![KPI Summary](images/gold_kpi_summary.png)
![Product Performance](images/gold_product_performance.png)
![Daily Sales Trend](images/gold_daily_trend.png)
![Payment Method Analysis](images/payment_method_analysis.png)
![Service Type Analysis](images/gold_service_type_analysis.png)

---

## 📊 Power BI Dashboard

The Gold-layer views are connected to a **Power BI** report (`powerBI/sales_dashboard.pbix`) that provides interactive visualizations across all KPIs and analytical dimensions.

![Sales Dashboard](images/sales_dashboard.png)

---

## 🔧 Databricks Job

The pipeline was automated as a **Databricks Job** orchestrating all three notebooks in sequence:

```
sales_bronze → sales_silver → sales_gold
```

![Databricks Job](images/databricks_job.png)

---

## 🛠️ Tech Stack

| Tool | Purpose |
|---|---|
| **Databricks** | Unified analytics platform |
| **Apache Spark (PySpark)** | Distributed data processing |
| **Delta Lake** | ACID-compliant storage format |
| **Unity Catalog** | Data governance & namespace management |
| **SQL** | Gold-layer aggregations and view definitions |
| **Power BI** | Business intelligence & dashboarding |

---

## 🚀 How to Run

1. **Upload** `cafe_sales.csv` to your Databricks Unity Catalog Volume at `/Volumes/cafe/sales/cafe_sales/`.
2. **Import** the three notebooks into your Databricks workspace.
3. **Run in order:**
   - `sales_bronze.ipynb` → Creates `bronze_sales` Delta table
   - `sales_silver.ipynb` → Creates `silver_sales` Delta table
   - `sales_gold.ipynb`  → Creates all Gold analytical views
4. **Connect** Power BI to your Databricks workspace and open `sales_dashboard.pbix`.

