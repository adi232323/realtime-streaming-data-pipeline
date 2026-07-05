# Real-Time Streaming Data Pipeline with Apache Flink & Kafka

An end-to-end distributed stream processing application built on Ubuntu. This pipeline ingests high-velocity streaming transaction data (mock retail orders) into an Apache Kafka topic, processes it in real time using an Apache Flink application engine, and computes rolling analytics using a 10-second tumbling processing window.

## 🏗️ Architecture & Component Layout

* **Data Producer:** Simulates e-commerce checkout events by streaming JSON data into Kafka.
* **Apache Kafka:** Acts as the high-throughput, low-latency distributed messaging backbone.
* **Apache Flink:** Consumes the unstructured stream, handles object deserialization, groups items via distributed keys (`keyBy`), and aggregates data across time-bound execution blocks.
* **Docker Container Engine:** Orchestrates separate isolation zones for Zookeeper, Kafka, and the Flink JobManager/TaskManager topology.

---

## 🛠️ Prerequisites & Environment Setup

This project is configured specifically for **Ubuntu / Linux environments** running the following core toolchains:

* **Java 11 or higher** (OpenJDK)
* **Apache Maven 3.x+**
* **Docker & Docker Compose**

---

## 🚀 Quick Start Guide

### 1. Boot up the Infrastructure
Spin up the decoupled messaging and computation clusters using Docker in detached mode:
```bash
docker-compose up -d
