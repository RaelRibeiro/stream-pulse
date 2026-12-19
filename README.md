# StreamPulse

Replay-safe sales ingestion with Python, Kafka, PostgreSQL and a Spark audit.

```mermaid
flowchart LR
A["Kafka sales"] --> B["Validate and normalize UTC"] --> C["Transactional store"] --> D["Offset commit"] --> E["Hourly totals"]
```

## Run and verify

Run `python pulse.py` with Python 3.12 for a self-contained SQLite replay. The sample contains a duplicate, a conflicting ID and a malformed timestamp. The two valid sales total 499 cents. Run `python load.py` to measure 100 sequential batches of 200 deliveries including 50% retries.

Install requirements.txt and set BROKERS and PULSE_DB for a Kafka sales topic and PostgreSQL database. Each worker commits durable records before committing consumer offsets. A crash between these steps replays data safely. Limit access to the rejects table and use synthetic events for demos. Run `spark-submit --master local[2] spark_report.py` with Java 17 to recompute totals from the fixture using the first valid occurrence of each ID. Live broker operation and Spark throughput are outside the SQLite benchmark.

```sh
python -m unittest -v && python load.py
```

## Local measurements

| Scenario | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|
| SQLite batch | 3.4682 | 5.1936 | 6.4785 |

The local run processed 10,000 distinct events and 10,000 retries in 100 SQLite transactions. The [sample log](benchmarks/local.json) records one local run with synthetic data. These numbers describe the measured workload only. Production capacity depends on traffic patterns, external calls and deployment resources.
