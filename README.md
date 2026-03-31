# Real-Time Road Accident Analytics Dashboard

An end-to-end streaming data engineering project that ingests road accident events, processes them in real time, stores analytics-ready aggregates in Postgres, orchestrates the workflow with Kestra, and serves a peer-accessible dashboard through Streamlit.

## Project Objective

The goal of this project is to apply the core concepts from the Data Engineering Zoomcamp course to build a complete end-to-end data pipeline and dashboard.

This project focuses on streaming analytics for road accident data. The pipeline ingests accident records, transforms them into multiple aggregated views, and exposes the results through an interactive dashboard.

## Problem Statement

Road accident data contains useful operational and analytical signals such as:

- which cities experience the most accidents
- what severity levels are most common
- what causes appear most frequently
- how accidents are distributed by hour, weather, and state
- how accident patterns evolve over time

The challenge is to build a reproducible streaming pipeline that:

1. ingests accident events continuously
2. processes them in near real time
3. stores transformed analytics tables for downstream consumption
4. orchestrates all operational steps automatically
5. provides a dashboard with categorical and temporal visualizations

This project solves that by using Kafka-compatible streaming ingestion, Flink stream processing, Postgres as the serving warehouse, Kestra as the orchestrator, and Streamlit as the dashboard layer.

## Dataset

The dataset used in this project is a CSV file of accident records located at:

- `./data/accidents.csv`

Relevant columns include:

- `accident_id`
- `city`
- `state`
- `date`
- `time`
- `hour`
- `weather`
- `cause`
- `accident_severity`
- `risk_score`

This dataset is published to Kafka as JSON records by the producer service.

## Pipeline Type

This project uses a **streaming** pipeline.

Reason:

- accident events are published to Kafka-compatible Redpanda
- Flink consumes the topic as a streaming source
- Postgres sink tables are updated continuously as the stream is processed

## Architecture

```text
CSV Dataset
   ↓
Python Producer
   ↓
Redpanda / Kafka Topic (accidents)
   ↓
PyFlink Streaming Job
   ↓
Postgres Aggregation Tables
   ↓
Streamlit Dashboard

Kestra orchestrates the end-to-end flow:
- create tables
- validate input data
- create Kafka topic
- run producer
- stop old Flink jobs
- run Flink job
- validate output
```

## Technologies Used

This project does not use cloud infrastructure. It runs locally with Docker Compose for reproducibility.

### Core technologies

- `Docker Compose`
  Used to run the full local stack consistently.

- `Redpanda`
  Kafka-compatible streaming platform used as the event broker.

- `Apache Flink`
  Stream processing engine used for real-time aggregations and time-windowed analytics.

- `PyFlink Table API`
  Used to define source tables, JDBC sinks, and aggregation queries.

- `Postgres`
  Used as the analytics serving layer for dashboard-ready tables.

- `Kestra`
  Used for workflow orchestration and fully automated execution of the streaming pipeline.

- `Streamlit`
  Used to build a simple, accessible dashboard for peers and reviewers.

### Supporting tools

- `Python`
- `pandas`
- `plotly`
- `SQLAlchemy`
- `psycopg2`

## End-to-End Workflow

The Kestra pipeline currently runs in this order:

1. `create_table`
2. `data_quality_check`
3. `create_kafka_topic`
4. `run_producer`
5. `stop_existing_flink_jobs`
6. `run_flink_job`
7. `validate_output`

This means the pipeline is fully automated and does not require manual intervention between ingestion, transformation, and validation.

## Data Quality Check

Before publishing any events to Kafka, Kestra runs a quality validation step on the CSV.

The quality check validates:

- required columns exist
- no required fields are empty
- `hour` is between `0` and `23`
- `accident_severity` is one of:
  - `minor`
  - `major`
  - `fatal`
- `accident_id` values are unique

This prevents bad source data from entering the stream.

## Flink Transformations

The Flink job reads from the Kafka topic `accidents` and writes multiple JDBC sink tables into Postgres.

### Base aggregation tables

- `accidents_by_city`
- `accidents_by_severity`
- `accidents_by_cause`
- `accidents_by_hour`
- `accidents_by_weather`
- `accidents_by_state`

### Time-windowed aggregation tables

- `accidents_by_city_daily`
- `accidents_by_severity_daily`
- `accidents_by_weather_6h`

These tables support both current distribution analysis and time-based dashboard views.

## Postgres Sink Tables

The dashboard reads from these serving tables:

- `accidents_by_city`
- `accidents_by_severity`
- `accidents_by_cause`
- `accidents_by_hour`
- `accidents_by_weather`
- `accidents_by_state`
- `accidents_by_city_daily`
- `accidents_by_severity_daily`
- `accidents_by_weather_6h`

## Dashboard

This project uses **Streamlit** for the dashboard.

Why Streamlit:

- it is explicitly allowed by the course requirements
- it is simple to run locally
- it makes the dashboard easy to access for peers
- it allows complete control over chart selection and layout

The Streamlit app is located at:

- `./src/dashboard/app.py`

### Dashboard tiles included

The current dashboard includes:

- `Accident Severity Distribution`
  A categorical chart showing accident counts by severity.

- `Daily Trend for Top Cities`
  A temporal line chart showing accident counts over time for the top 5 cities.

Additional charts included:

- `Accidents by City`
- `Weather Trend in 6-Hour Windows`

These satisfy the course dashboard requirement of having:

- at least one categorical distribution tile
- at least one temporal distribution tile

## Current File Structure

```text
.
├── docker-compose.yaml
├── README.md
├── kestra-admin.txt
├── docker
│   ├── Dockerfile.flink
│   └── Dockerfile.streamlit
├── kestra
│   └── streaming-pipeline.yaml
└── src
    ├── dashboard
    │   └── app.py
    ├── flink
    │   └── flink_job.py
    └── producer
        ├── Dockerfile
        └── producer_accidents.py
```

## Reproducibility

This project is designed to be reproducible locally with Docker Compose.

### Prerequisites

Install:

- Docker
- Docker Compose

Optional but helpful:

- `curl`
- `psql`

## How To Run The Project

### 1. Clone the repository

```bash
git clone <your-repo-url>
cd de-zoomcamp-project-1
```

### 2. Start the full stack

```bash
docker compose up -d
```

This starts:

- Redpanda
- Flink JobManager
- Flink TaskManager
- Postgres
- Kestra
- Kestra bootstrap service
- Producer helper container
- Streamlit dashboard

### 3. Open Kestra

Kestra UI:

- [http://localhost:8082](http://localhost:8082)

Login details:

- email: `admin@admin.com`
- password: `Admin@12345`

### 4. Trigger the pipeline

In Kestra:

1. open the `de.zoomcamp` namespace
2. open the `streaming-pipeline` flow
3. click `Execute`

Or rely on the imported flow and run it from the UI whenever needed.

### 5. Wait for the execution to complete

The successful run should pass:

- `create_table`
- `data_quality_check`
- `create_kafka_topic`
- `run_producer`
- `stop_existing_flink_jobs`
- `run_flink_job`
- `validate_output`

### 6. Open the dashboard

Streamlit dashboard:

- [http://localhost:8501](http://localhost:8501)

This is the final screen where peers or reviewers can inspect the charts.

## How To Navigate To The Dashboard

If you want the shortest path from startup to visuals:

1. run `docker compose up -d`
2. open Kestra at [http://localhost:8082](http://localhost:8082)
3. log in with:
   - `admin@admin.com`
   - `Admin@12345`
4. execute the `streaming-pipeline`
5. wait until the flow finishes with `SUCCESS`
6. open Streamlit at [http://localhost:8501](http://localhost:8501)
7. view:
   - categorical chart: severity distribution
   - temporal chart: daily trend for top cities

## What The Dashboard Shows

### Categorical view

- severity distribution of accident data

### Temporal view

- daily trend for top cities

### Additional supporting views

- city-level accident counts
- weather trend over 6-hour windows

## Why This Project Meets The Course Objective

This project covers the core parts of the capstone objective:

- selected a dataset of interest
- built a streaming pipeline
- used stream-processing technology
- created transformed serving tables in Postgres
- built a dashboard with required tiles
- provided reproducible local instructions

## Evaluation Criteria Mapping

### Problem description

Covered in:

- `Project Objective`
- `Problem Statement`

### Data ingestion

Covered by:

- Redpanda topic
- Python producer
- Flink streaming consumer
- Kestra orchestration

### Data warehouse

Covered by:

- Postgres sink tables used as analytics-serving tables

### Transformations

Covered by:

- Flink SQL transformations in `./src/flink/flink_job.py`

### Dashboard

Covered by:

- Streamlit dashboard with multiple tiles including categorical and temporal charts

### Reproducibility

Covered by:

- Docker Compose setup
- clear run steps
- documented login and URLs

## Known Limitations

- The project currently runs locally rather than in the cloud.
- Kestra repository state still uses in-memory storage.
- Postgres is used as a serving analytics store, not a cloud data warehouse.
- The dashboard is local unless you deploy it for public or peer access.

## Possible Next Improvements

- deploy Streamlit publicly so peers can access it remotely
- persist Kestra state in Postgres
- add more Flink windowed aggregations
- add tests and CI/CD
- add map-based visualizations using geographic sink tables
- add filters in the Streamlit dashboard

## Important Project Files

- `./docker-compose.yaml`
- `./kestra/streaming-pipeline.yaml`
- `./src/flink/flink_job.py`
- `./src/producer/producer_accidents.py`
- `./src/dashboard/app.py`

## Summary

This project builds a real-time road accident analytics pipeline using Redpanda, Flink, Postgres, Kestra, and Streamlit. It validates source data, processes events in real time, creates dashboard-ready aggregate tables, and exposes a local dashboard that satisfies the capstone requirements for both categorical and temporal visualizations.
