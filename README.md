# Distributed WordCount Failover Cluster

This project demonstrates a Hadoop-like distributed word count system built with Python, Flask, and Docker Compose. A master node splits a CSV dataset into chunks, sends work to worker nodes, and performs a final reduce step after collecting mapped word counts.

## Highlights

- Distributed master/worker processing flow
- Circular failover when a worker is unavailable
- Docker Compose setup for running the cluster locally
- Included dataset, prompt notes, screenshots, and report document

## Project Structure

```text
.
|-- hadoop-cluster/
|   |-- data.csv
|   |-- docker-compose.yml
|   `-- scripts/
|       |-- master.py
|       |-- worker.py
|       `-- requirements.txt
|-- PROMPTS/
|-- RESULTS IMAGES/
`-- BigData_Assignment_FaisalJamil.docx
```

## Run The Project

1. Open a terminal in `hadoop-cluster`.
2. Start the cluster:

```bash
docker compose up
```

3. To stop the cluster:

```bash
docker compose down
```

## Main Idea

- `master.py` performs health checks, splits the dataset, distributes chunks, applies circular failover, and reduces the final result.
- `worker.py` exposes simple HTTP endpoints for health checks, chunk processing, and sending mapped results back to the master.

## Repository Name

Suggested GitHub repository name: `distributed-wordcount-failover-cluster`
