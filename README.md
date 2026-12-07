# Earthquake Alert Router

Big Data course project · Idea 10

The pipeline polls the USGS earthquake feed once a minute. Apache NiFi splits the response into individual events, filters out non-earthquake records, deduplicates events by ID, and routes them by magnitude. Kafka carries one JSON event per message on `quake-events`. PySpark Structured Streaming prints the count and average depth in kilometres for each magnitude class and five-minute UTC window.

| Magnitude | NiFi route | Spark class |
| --- | --- | --- |
| Below 2.5 | low | LOW |
| 2.5 to below 4.5 | monitor | MEDIUM |
| 4.5 and above | alert | HIGH |

## Project team

- Amira Magdy (Team Leader)
- Ali Abdou
- Salma salah
- Amr Yasser
- Zeinab Mahmoud
- Mohamed Hindawy

## Review and run

1. Follow the [setup and run guide](docs/RUNBOOK.md) to start Kafka, import the NiFi template and run Spark.
2. Use the [demo and test checklist](docs/DEMO.md) for the live, offline and direct Kafka demonstrations.
3. Open the [evidence index](evidence/README.md) for test inputs, expected counts and evidence status.

| Folder | Contents |
| --- | --- |
| `nifi/` | NiFi 1.28.1 XML template with live and saved-feed inputs |
| `spark/` | Structured Streaming application and saved-feed replay helper |
| `data/` | Two saved USGS GeoJSON responses |
| `docs/` | Setup, Kafka commands, and demonstration steps |
| `evidence/` | Test evidence index |
| `submission/` | Presentation and cover-sheet draft |

Open the [PowerPoint presentation](submission/Earthquake_Alert_Router_Presentation.pptx) and the [Selected Topics cover draft](submission/Selected_Topics_Cover_Draft.docx).

The data comes from the [USGS real-time GeoJSON feeds](https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php).
