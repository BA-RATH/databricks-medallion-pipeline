# End-to-End Medallion Architecture Pipeline – Databricks & PySpark

This project implements a realistic **Medallion Architecture** (Bronze → Silver → Gold) using **Databricks, PySpark, and Delta Lake**.

It demonstrates core **Data Engineering** skills:

- Raw data ingestion from JSON into **Bronze**
- Data cleaning and dimensional modeling in **Silver**
- Business-level aggregates and analytics in **Gold**
- Config-driven paths (`conf/paths.yaml`)
- Reusable PySpark utilities for I/O

---

## 🧱 Tech Stack

- **Databricks**
- **PySpark**
- **Delta Lake**
- **Medallion Architecture (Bronze / Silver / Gold)**
- **YAML-based configuration**

---

## 🗂 Project Structure

```text
databricks-medallion-pipeline/
├── README.md
├── conf/
│   └── paths.yaml
├── src/
│   ├── utils.py
│   ├── bronze_ingest.py
│   ├── silver_transform.py
│   ├── gold_aggregate.py
├── notebooks/
│   ├── batch_pipeline.ipynb
├── html view/
│   ├── batch_pipeline.html
└── sample-data/
    ├── customers.json
    ├── orders.json
    ├── payments.json
