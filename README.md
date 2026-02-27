# 🌍 Real-Time Global Weather Analytics Pipeline

## 🚀 Overview

A distributed real-time weather analytics system built using Apache Kafka and PySpark Structured Streaming.  
The pipeline ingests live weather telemetry across 100+ global cities and performs rolling aggregations and anomaly detection in real time.

This project demonstrates:

- Event-driven architecture
- Distributed streaming systems
- Stateful stream processing
- Windowed aggregations
- Real-time anomaly detection
- Fault-tolerant data pipelines

---

## 🏗 Architecture

Open-Meteo API  
        ↓  
Kafka Producer (Python)  
        ↓  
Apache Kafka (Topic: global-weather)  
        ↓  
PySpark Structured Streaming  
        ↓  
Window Aggregations + Anomaly Detection  
        ↓  
Console / Future: DB / Dashboard  

---

## 🛠 Tech Stack

- Python
- Apache Kafka
- PySpark Structured Streaming
- Databricks (optional deployment)
- Open-Meteo API
- Git & GitHub

---

## 📡 Data Source

Open-Meteo API  
Live weather telemetry including:

- Temperature
- Wind Speed
- Humidity
- Precipitation
- Pressure

Data sourced from:
- NOAA
- Météo-France
- Deutscher Wetterdienst

No API key required.

---

## ⚙️ Features

### 1️⃣ Real-Time Multi-City Ingestion
- Streams weather data from 100+ global IT and tech hubs.
- Each reading published as a discrete Kafka event.
- Event timestamped using UTC ISO format.

### 2️⃣ Event-Time Processing
- Structured Streaming with watermarking.
- 5-minute sliding windows.
- Timezone-aware timestamp conversion.

### 3️⃣ Window-Based Aggregations
- Rolling average temperature
- Rolling average wind speed
- Region-wise partitioned analytics

### 4️⃣ Real-Time Anomaly Detection
- Threshold-based anomaly detection.
- Flags:
  - HEAT_ANOMALY
  - COLD_ANOMALY
  - NORMAL
- Z-score logic for statistical deviation detection.

### 5️⃣ Fault-Tolerant Producer
- Retry mechanism
- Timeout handling
- Graceful error recovery

---

## 📂 Project Structure
