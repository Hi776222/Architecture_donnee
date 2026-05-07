- Big Data Streaming & Analytics Pipeline Project

  Project Overview

This project is a **real-time Big Data pipeline** that collects, processes, and visualizes streaming data using modern data engineering tools.

It simulates a full **data engineering architecture**:

**Kafka → Spark → MinIO (Bronze / Silver / Gold) → Dashboard (Streamlit)**

---

 🧠 Architecture

```
Data Producer
     ↓
Kafka (Streaming)
     ↓
Consumer
     ↓
MinIO (Bronze Layer)
     ↓
Spark Processing
     ↓
MinIO (Silver Layer)
     ↓
Analytics / Aggregation
     ↓
MinIO (Gold Layer)
     ↓
Streamlit Dashboard
```


 ⚙️ Technologies Used

* 🐍 Python
* 🔥 Apache Kafka (Real-time streaming)
* ⚡ Apache Spark (Data processing)
* ☁️ MinIO (Data lake storage)
* 🌐 Streamlit (Dashboard UI)
* 🔄 Airflow (Pipeline orchestration)
* 🐳 Docker (optional for services)


 📁 Project Structure

```
project/
│
├── producer.py              # Sends data to Kafka
├── consumer.py              # Reads Kafka & stores in MinIO (Bronze)
├── silver_transform.py     # Cleans & transforms data (Silver layer)
├── gold_analytics.py       # Aggregation (Gold layer)
│
├── dashboard.py            # Streamlit dashboard
│
├── airflow/
│   └── dags/               # Airflow pipelines
│
├── data/                   # Local test data
└── README.md
```


 How to Run the Project

 1️⃣ Start Kafka & MinIO

Make sure services are running:

```bash
docker-compose up -d
```


 2️⃣ Run Data Producer

```bash
python producer.py
```


 3️⃣ Run Consumer (Bronze Layer)

```bash
python consumer.py
```



4️⃣ Run Spark Transformation (Silver Layer)

```bash
python silver_transform.py
```


 5️⃣ Run Analytics (Gold Layer)

```bash
python gold_analytics.py
```


 6️⃣ Launch Dashboard

streamlit run dashboard.py

Then open:

http://localhost:8501


 Features

* 📡 Real-time data ingestion (Kafka)
* 🗄️ Data lake storage (MinIO)
* 🧹 Data cleaning & transformation (Spark)
* 📈 Analytics layer (Gold data)
* 📊 Interactive dashboard (Streamlit)
* 🔄 Automated pipelines (Airflow)



 Common Issues

 Dashboard shows 0 data

* Check if **Silver bucket is empty**
* Ensure Spark pipeline is running

data in MinIO

* Verify Kafka producer & consumer are working

 Pipeline not updating

* Restart Airflow or rerun scripts manually


 🛠️ Troubleshooting Tip

Check MinIO:

```
http://localhost:9001
```

Verify folders:

* bronze/
* silver/
* gold/



  Project Goal

This project demonstrates a full **end-to-end Data Engineering pipeline**, including:

* Streaming ingestion
* Data lake architecture
* Batch + streaming processing
* Real-time visualization

 👨‍💻 Author

**Student in AI & Data Engineering**
Passionate about Big Data, Machine Learning, and Intelligent Systems.

