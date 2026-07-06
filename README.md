# Real-Time Transaction Fraud Detection Pipeline

An event-driven fraud detection system built with Python, Apache Kafka, PostgreSQL, Docker, and SQL.

This project simulates a stream of credit card transactions, processes them in real time, applies fraud detection rules, and stores fraudulent transactions in a PostgreSQL database.

## Project Demo

### Producer – Streaming Transactions

![Producer](images/producer.png)

---

### Consumer – Fraud Detection

![Consumer](images/consumer.png)

---

### PostgreSQL – Stored Fraudulent Transactions

![PostgreSQL](images/postgres.png)

---

### Docker Containers

![Docker](images/docker.png)

## Architecture

```
                +--------------------+
                |   producer.py      |
                | Transaction Stream |
                +---------+----------+
                          |
                          v
                +--------------------+
                |   Apache Kafka     |
                | transactions topic |
                +---------+----------+
                          |
                          v
                +--------------------+
                |   consumer.py      |
                | Fraud Detection    |
                +---------+----------+
                          |
                          v
                +--------------------+
                |    PostgreSQL      |
                | Fraud Records      |
                +--------------------+
```

---

## Features

- Event-driven architecture
- Real-time transaction streaming
- Apache Kafka message broker
- Fraud detection rule engine
- Sliding window transaction monitoring
- PostgreSQL persistence
- Dockerized infrastructure
- Unit tested with pytest
- Automatic database table creation
- Connection retry logic for Kafka and PostgreSQL

---

## Fraud Detection Rules

The system flags transactions when:

- A transaction amount exceeds **$10,000**
- More than **3 transactions** are made by the same account within **10 seconds**

Flagged transactions are immediately written into PostgreSQL.

---

## Tech Stack

- Python 3.12
- Apache Kafka
- PostgreSQL
- Docker & Docker Compose
- SQL
- pytest
- kafka-python
- psycopg

---

## Project Structure

```
.
├── consumer.py
├── producer.py
├── fraud_detector.py
├── docker-compose.yml
├── requirements.txt
├── TESTING.md
├── tests/
└── README.md
```

---

## Installation

Clone the repository:

```bash
git clone https://github.com/safaribenitha/real-time-transaction-fraud-detection-pipeline.git
cd real-time-transaction-fraud-detection-pipeline
```

Create a virtual environment:

```bash
python -m venv .venv
```

Activate it:

### Windows

```bash
.venv\Scripts\activate
```

Install dependencies:

```bash
pip install -r requirements.txt
```

---

## Running the Project

Start Docker services:

```bash
docker compose up -d
```

Start the consumer:

```bash
python consumer.py
```

In another terminal start the producer:

```bash
python producer.py
```

---

## Running Tests

```bash
pytest
```

---

## Database

The consumer automatically creates the table:

```
fraudulent_transactions
```

All detected fraudulent events are stored there.

---

## Future Improvements

- Redis cache
- Airflow orchestration
- Kubernetes deployment
- CI/CD with GitHub Actions
- Grafana monitoring
- Prometheus metrics
- Cloud deployment (GCP)

---

## Author

**Safari Umutesi Benitha**

Automation and Robotics Student  
Interested in Data Engineering, Backend Engineering, and Distributed Systems.