![img.png](img.png)
![img_1.png](img_1.png)

# View My Analysis in 

### Data analysis: DatabricksDataAnalysisNotebook.ipynb

# 🚀 Setup & Run Instructions

## 1. Prerequisites
- Install Docker Desktop

---

## 2. Start Services
```bash
sh airflowstartup.sh
```
### This will start:

* Airflow
* Spark
* MySQL

---


## 3. Configure Airflow Connection

Go to Airflow UI → Admin → Connections and add:

Connection ID: spark_default
Configure Spark cluster details accordingly

---


## 4. MySQL Access

Use the following credentials:

Host: localhost
Port: 3308
User: root
Password: root
Database: ecommerce

---

## 5. Run Pipeline

Open Airflow UI
Trigger DAG: daily_sales_pipeline
⚙️ Pipeline Overview

The pipeline performs:

Data ingestion from multiple vendor files
Data cleaning and standardization
Storage in MySQL (raw + transformed tables)
Final aggregation → daily_sales table
Export → daily_sales.csv (in /opt/output)

📊 Output
MySQL Tables
Raw vendor data
Cleaned datasets
Final daily_sales table
CSV Export
daily_sales.csv