# Earthquake Alert Router

Big Data course project · Idea 10

The pipeline polls the USGS `all_hour` earthquake feed once a minute. Apache NiFi splits the response into single events, keeps earthquakes only, drops repeated event IDs, drops events below magnitude 2.5, labels the rest `ALERT` or `NORMAL`, and builds one flat JSON record per event. NiFi publishes each record to the Kafka topic `quake-events` and also writes the records to a JSONL file on disk. PySpark Structured Streaming reads the topic and prints, for every 10-minute event-time window and magnitude class, the number of events, the number of alerts, the average depth and the largest magnitude.

```json
{"id":"us6000uepy","mag":4.6,"place":"58 km NE of Camiña, Chile","time":1796088718936,"depth":128.8,"level":"ALERT"}
```

| Magnitude | NiFi | Kafka `level` |
| --- | --- | --- |
| Below 2.5, or no magnitude | dropped (`unmatched`) | not published |
| 2.5 to below 4.5 | `normal` route → `Label NORMAL` | `NORMAL` |
| 4.5 and above | `alert` route → `Label ALERT` | `ALERT` |

Team rule: records whose USGS `type` is not `earthquake` (explosions, quarry blasts) are dropped before routing.

## Project team

- Amira Magdy (Team Leader)
- Ali Abdou
- Salma salah
- Amr Yasser
- Zeinab Mahmoud
- Mohamed Hindawy

## Review and run

1. Follow the [setup and run guide](docs/RUNBOOK.md) to start Kafka, import the NiFi template and run Spark.
2. Use the [demo and test checklist](docs/DEMO.md) for the live, offline, manual input and failure tests. The offline path uses the included data and needs no USGS connection.
3. [Requirements and test status](docs/REQUIREMENTS.md) maps every requirement to its source, implementation, demo step and test result.
4. The [evidence index](evidence/README.md) lists the test results, logs and screenshots.

| Folder | Contents |
| --- | --- |
| `nifi/` | NiFi 1.28.1 XML template: live, saved-feed and manual inputs, routing, JSON build, Kafka and file outputs |
| `kafka/` | Kafka 3.9.1 local broker configuration and launcher |
| `spark/` | Structured Streaming job (with optional filters by magnitude, level, place and depth) and the saved-feed replay helper |
| `tools/` | Manual Kafka producer for when NiFi is stopped, and the Kafka UI launcher (`tools/kafka-ui/`) |
| `data/` | Saved USGS responses, the expected Kafka messages, and manual input examples |
| `docs/` | Setup, demonstration, requirements, and the [course project ideas handout](docs/course-project-ideas.pdf) |
| `evidence/` | Test results, logs and screenshots |
| `submission/` | Presentation, demo guide, cover-sheet draft and the two hand-in packages |

`Earthquake_Alert_Router_Demo_Guide.docx` in `submission/` still describes the first version, which published the raw USGS feature and kept events below 2.5. Use `docs/DEMO.md` instead.

The data comes from the [USGS real-time GeoJSON feeds](https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php).
