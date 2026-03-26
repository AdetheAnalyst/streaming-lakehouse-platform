# Real-Time Streaming Lakehouse

> Kafka → PySpark Structured Streaming → Delta Lake pipeline with schema evolution, ACID transactions, and a dbt semantic layer — a full medallion architecture built for production.

## Architecture

```
[Event Sources]  →  Kafka  →  PySpark Streaming  →  Delta Lake
                                                        │
                                           ┌────────────▼────────────┐
                                           │   Medallion Architecture │
                                           │  Bronze → Silver → Gold  │
                                           └────────────┬────────────┘
                                                        │
                                                   dbt models
                                                        │
                                                  BI / Analytics
```

## Tech Stack
| Layer | Tool |
|---|---|
| Ingestion | Apache Kafka 3.6 |
| Processing | PySpark 3.5 + Structured Streaming |
| Storage | Delta Lake 3.0 (S3 / GCS / ADLS) |
| Transformation | dbt-spark |
| Orchestration | Apache Airflow 2.8 |
| Schema Registry | Confluent Schema Registry |
| Monitoring | Prometheus + Grafana |

## Getting Started
```bash
# Start local stack
docker-compose up -d

# Run producer (generates sample events)
python src/producers/event_producer.py --topic orders --rate 100

# Submit Spark streaming job
spark-submit \
  --packages io.delta:delta-spark_2.12:3.0.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  src/consumers/streaming_consumer.py

# Run dbt transformations
cd dbt && dbt run --select silver+ --target prod
```

## Key Design Decisions
- **Schema evolution**: Delta Lake schema enforcement + evolution handles upstream schema changes gracefully.
- **Exactly-once semantics**: Kafka transactions + Delta Lake ACID ensures no duplicates or data loss.
- **Backpressure**: Spark `maxOffsetsPerTrigger` prevents consumer lag from cascading.
- **Upserts via MERGE**: Delta MERGE INTO handles late-arriving and out-of-order events correctly.
