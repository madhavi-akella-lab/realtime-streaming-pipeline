# Real-Time Streaming Pipeline
### Azure Event Hub + Databricks Structured Streaming + Delta Lake

---

> Built for a client needing operational dashboards updated in near real-time rather than overnight batch jobs. The existing batch pipeline created a 12–16 hour data lag that made operational decision-making impossible. This streaming pipeline reduced that to under 60 seconds.

---

## Architecture Decisions — and Why

This pipeline had three hard requirements:
1. Near real-time latency (under 60 seconds end-to-end)
2. Zero data loss — every event must be processed exactly once
3. Downstream dashboards can read concurrently while writes are happening

Those three requirements together pushed toward **Azure Event Hub + Databricks Structured Streaming + Delta Lake** rather than simpler alternatives.

**Why Event Hub over Kafka?**  
Managed service — no cluster maintenance. Native Azure integration. Partitioned for parallel consumption. For this use case the operational simplicity outweighed Kafka's additional flexibility.

**Why Structured Streaming over Spark Streaming (DStreams)?**  
Unified API. Better fault tolerance. Exactly-once semantics natively. DStreams are legacy at this point.

**Why Delta Lake as the sink?**  
Concurrent reads while streaming writes are in progress — critical for live dashboards. ACID guarantees. Schema enforcement. Time-travel for debugging. Standard Parquet/CSV can't do any of this reliably under concurrent load.

---

## The Pipeline

```
IoT devices / Application events
           │
           ▼
    Azure Event Hub
    ├── Partition 0 ──┐
    ├── Partition 1 ──┤──► Databricks Structured Streaming
    ├── Partition 2 ──┤         │
    └── Partition 3 ──┘         ├── Schema validation
                                ├── Null handling
                                ├── Business rule application
                                ├── Timestamp normalization
                                └── Enrichment joins
                                         │
                                         ▼
                                    Delta Lake
                                    (Streaming sink)
                                         │
                                         ▼
                              Power BI / Dashboards
                              (Concurrent reads)
```

---

## Core Streaming Code

```python
# Read stream from Event Hub
df_stream = (spark
    .readStream
    .format("eventhubs")
    .options(**event_hub_conf)
    .load()
    .select(
        col("body").cast("string").alias("raw_event"),
        col("enqueuedTime").alias("event_timestamp"),
        col("partition").alias("source_partition")
    )
)

# Parse and transform
df_transformed = (df_stream
    .select(from_json(col("raw_event"), event_schema).alias("data"), "event_timestamp")
    .select("data.*", "event_timestamp")
    .filter(col("event_id").isNotNull())
    .withColumn("processed_ts", current_timestamp())
    .withWatermark("event_timestamp", "10 minutes")  # Handle late arrivals
)

# Write to Delta Lake with checkpointing
(df_transformed
    .writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .option("mergeSchema", "true")
    .trigger(processingTime="30 seconds")
    .start(delta_output_path)
)
```

---

## Fault Tolerance — How It Actually Works

**Checkpointing** saves the stream's progress to ADLS Gen2 after every micro-batch. If the cluster crashes mid-batch:
- Spark reads the last checkpoint on restart
- Replays only unprocessed events from Event Hub
- No manual intervention needed
- No duplicate records

**Watermarking** handles the reality that distributed systems deliver events out of order. A 10-minute watermark means events arriving up to 10 minutes late are still processed correctly. Events older than 10 minutes are dropped with a warning logged.

**Event Hub retention** is set to 24 hours. If the streaming pipeline goes down entirely, the events wait in Event Hub and are processed in order when the pipeline restarts — no data loss even for extended outages.

---

## Monitoring

Three things are monitored continuously:

```
Stream lag         → How far behind real-time is the pipeline?
Batch duration     → Is each micro-batch completing faster than the trigger interval?
Record count       → Are we processing the expected volume per batch?
```

Alerts fire to email if:
- Stream lag exceeds 5 minutes
- Batch duration exceeds trigger interval (backpressure indicator)
- Zero records processed for 10+ consecutive batches

---

## Lessons from Production

**Trigger interval matters more than you think.** 30 seconds was chosen after testing 10s, 30s, and 60s. 10 seconds created too many small Delta Lake files (compaction overhead). 60 seconds was too much latency for the dashboard use case. 30 seconds was the sweet spot.

**Broadcast joins in streaming need care.** Static dimension tables used for enrichment must be refreshed periodically or they become stale. Solved by reloading dimension broadcasts every 30 minutes.

**Schema evolution is inevitable.** Event producers change their payload structure. Delta Lake's `mergeSchema` option handles additive changes automatically — saved multiple pipeline restarts.

---

*Madhavi Akella · [madhavi-akella.netlify.app](https://madhavi-akella.netlify.app) · github.com/madhavi-akella-lab*
