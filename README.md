# Wikimedia Stream Analytics

An end-to-end big-data pipeline over the **live Wikimedia edit stream**. The stream covers every Wikimedia project: Wikipedia in all languages, Wikidata, Commons, Wiktionary and more. A Java producer pushes every edit into **Kafka**. A consumer writes the edits to CSV, and **Apache Spark** runs batch analytics (Spark SQL + MLlib) and **Structured Streaming** on top of them.

```
stream.wikimedia.org (SSE)
        │  WikiStreamProducer (OkHttp SSE → Kafka)
        ▼
   Kafka topic: wiki-recentchanges
        │  EditCsvConsumer (parse + flatten → CSV)
        ▼
   data/*.csv ──► cleaning ──► data/wiki_clean.parquet
        │                              │
        ▼                              ▼
 02_spark_streaming.ipynb      01_batch_analysis.ipynb
 (windowed aggregations)       (5 analyses, Spark SQL + MLlib)
```

## Batch analyses (`notebooks/01_batch_analysis.ipynb`)

| # | Question | Method | Plot |
|---|---|---|---|
| 1 | Can we tell **bot vs. human** edits apart? | Logistic regression on edit size, hour, namespace, comment length, minor flag | ![](assets/01_bot_classifier.png) |
| 2 | How does the **edit rate** change over time? | Edits per minute (Spark windows) + moving-average trend | ![](assets/02_edit_rate.png) |
| 3 | Which edits are **anomalous** (possible vandalism)? | z-score on `byte_delta`, threshold \|z\| > 3 | ![](assets/03_anomalies.png) |
| 4 | Which wiki projects **behave alike**? | K-means on edit volume, bot share and average edit size (standardized) | ![](assets/04_clusters.png) |
| 5 | Is **bot activity tied to namespace**? | χ² test of independence | ![](assets/05_namespaces.png) |

## Streaming (`notebooks/02_spark_streaming.ipynb`)

Spark Structured Streaming with a file source. The recorded sample is split into chunks that "arrive" over time, and a windowed aggregation keeps a live top-10 of the most active wikis, re-plotted after every micro-batch.

## Tech stack

Java 21 · Apache Kafka 3.7 (KRaft) · OkHttp SSE · Jackson · Apache Spark 4 (PySpark, Spark SQL, MLlib, Structured Streaming) · pandas · matplotlib · Docker Compose · JUnit

## Running

```bash
# 1. Kafka + Jupyter (PySpark)
docker compose up -d

# 2. Build a fat JAR, then run the producer and consumer in separate terminals
mvn -q package
java -cp target/*-all.jar org.example.producer.WikiStreamProducer
java -cp target/*-all.jar org.example.consumer.EditCsvConsumer
#   env: BOOTSTRAP (default localhost:9092), TOPIC (wiki-recentchanges), OUT_DIR (data)

# 3. Open http://localhost:8888 and run the notebooks
```

A cleaned snapshot (`data/wiki_clean.parquet`) is included, so the batch notebook runs without collecting data first. The streaming notebook expects a `data/wiki_sample.csv` recorded by the consumer.

`docs/presentation.pptx` is the project presentation (in Serbian).

---

Project for the *Big Data* course at the School of Computing (RAF), Belgrade.
