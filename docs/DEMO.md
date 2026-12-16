# Demonstration and test checklist

The main recording uses the saved USGS hour feed. It follows the same NiFi processing path as the live feed and gives a fixed result to compare. For installation details, use the [setup and run guide](RUNBOOK.md).

## Prepare the recording

1. Start Kafka using the [setup and run guide](RUNBOOK.md). In a second Linux or Ubuntu/WSL shell with `KAFKA_HOME` set, create a fresh topic for the recording. Use a new suffix if `quake-demo-01` already contains messages.

   ```bash
   "$KAFKA_HOME/bin/kafka-topics.sh" --create --if-not-exists --topic quake-demo-01 \
     --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

   "$KAFKA_HOME/bin/kafka-topics.sh" --describe --topic quake-demo-01 --bootstrap-server localhost:9092
   ```

2. Import the NiFi template into a separate process group named **EAR Offline Demo**. Leave **InvokeHTTP** stopped. To keep the demo independent of old event IDs, create a **DistributedMapCacheServer** in the demo group with a free port such as **4558** and leave **Persistence Directory** blank. Set the demo group's imported cache client to **localhost:4558** and enable the server and client. **DetectDuplicate** uses that client.
3. In the stopped **PublishKafka_2_6** processor, set **Topic Name** to `quake-demo-01`. Set **GetFile → Input Directory** to the absolute folder path printed by the following PowerShell commands from the repository root. Set **Keep Source File** to **false** in this demo group so GetFile consumes only the copy. The original GeoJSON stays in `data/`.

   ```powershell
   $demoInput = (New-Item -ItemType Directory -Path 'quake-input/demo-01' -Force).FullName
   Copy-Item -LiteralPath 'data/usgs-all-hour.geojson' -Destination $demoInput
   $demoInput
   ```

4. Start the downstream processors from **SplitJson** through **PublishKafka_2_6**. Open a separate Kafka consumer terminal, then use **Run Once** on **GetFile** during the recording. The consumer exits after seven messages.

   ```bash
   "$KAFKA_HOME/bin/kafka-console-consumer.sh" --bootstrap-server localhost:9092 \
     --topic quake-demo-01 --from-beginning --max-messages 7 --property print.key=true
   ```

5. Once the seven messages have arrived in the test topic, start Spark in Windows from the repository root. On a new checkpoint it reads the retained records from the earliest offsets. For a fresh rehearsal, use a new topic and checkpoint.

   ```powershell
   $env:PYSPARK_PYTHON = py -3.10 -c "import sys; print(sys.executable)"
   spark-submit --master "local[*]" `
     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4 `
     spark/quake_stream.py --bootstrap localhost:9092 --topic quake-demo-01 `
     --checkpoint checkpoints/quake-demo-01
   ```

## Suggested timing for the screen recording

| Time | On screen | What to say |
| --- | --- | --- |
| 0:00–0:20 | Title slide and team | “Earthquake Alert Router processes the USGS earthquake feed and reports event counts and average depths by severity.” |
| 0:20–0:55 | NiFi canvas and controller services | “NiFi splits the response into events, keeps earthquake records, drops repeated IDs, and routes by magnitude. The cache stores event IDs for duplicate detection.” |
| 0:55–1:30 | GetFile, then the Kafka consumer | “I’m replaying a saved USGS response through GetFile. Each Kafka message carries one original event, keyed by event ID.” |
| 1:30–2:30 | Spark output | “Spark groups events into five-minute UTC windows. This sample has six low and one medium event. The output also shows average depth for each window and class.” |
| 2:30–3:00 | Evidence index or existing live capture | “The same downstream path can run with the live USGS source. The hand-in includes evidence for the live source, filtering, the cache, Kafka, and Spark.” |

Use the observed result from the recording. If you show an earlier screenshot, introduce it as an earlier run.

## Expected results from saved source files

| File | Records | LOW | MEDIUM | HIGH | Excluded |
| --- | ---: | ---: | ---: | ---: | ---: |
| `usgs-all-hour.geojson` | 7 | 6 | 1 | 0 | 0 |
| `usgs-all-day.geojson` | 277 | 197 | 55 | 24 | 1 explosion |

For the hour replay, the 16:45–16:50 UTC window has one LOW event at 3.0 km and one MEDIUM event at 10.0 km. The 17:15–17:20 UTC window has one LOW event at 13.08 km. These values come from the saved records. Spark update mode may print a window more than once as the count changes. Compare the last value for each window and class.

The day sample covers all three magnitude routes and the non-earthquake filter. For this test in NiFi, change the GetFile filename filter and inspect NiFi route and drop counts. A Spark replay of the larger sample can lose older windows if later event times advance the watermark first.

## Additional tests

| Test | Procedure | Evidence |
| --- | --- | --- |
| Live source | Run **InvokeHTTP** once with **SplitJson** paused, then resume SplitJson. Keep **GetFile** stopped for this test. | Source URL plus the Response queue or provenance |
| Filter | Use the day sample in an isolated flow with a fresh cache. Inspect matching routes and the non-earthquake drop. | Kept/dropped counts and the magnitude routes |
| Deduplication | Copy the hour sample into the demo inbox again and run **GetFile** once more with the same demo cache. Check NiFi provenance and Kafka. | Duplicate drops and no new records from the second copy |
| Restart | Stop Spark gracefully, then restart with the same topic and checkpoint. Restart NiFi if recording the joint recovery test. | Same checkpoint path, prior offsets, and new work after restart |
| Back-pressure | In the demo group, set the queue from **Filter Earthquakes** to **DetectDuplicate** to one object, pause DetectDuplicate, and feed the sample. Resume the processor and restore the original threshold. | Full queue, then the queue draining |
| Direct Kafka replay | Pause NiFi input and pipe the saved sample into a separate Kafka topic. Point Spark at that topic with a new checkpoint. | Kafka producer command and Spark result |

The submission includes an index of the existing test captures.

## Optional direct Kafka replay with real USGS data

From the clone root in Linux or Ubuntu/WSL, with `KAFKA_HOME` set, run the following commands. In the Spark command above, use `--topic quake-direct-demo --checkpoint checkpoints/quake-direct-demo`. For a fresh replay, use a new topic and checkpoint.

```bash
"$KAFKA_HOME/bin/kafka-topics.sh" --create --if-not-exists --topic quake-direct-demo \
  --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

set -o pipefail
python3 spark/replay_feed.py data/usgs-all-hour.geojson |
  "$KAFKA_HOME/bin/kafka-console-producer.sh" --bootstrap-server localhost:9092 --topic quake-direct-demo
```
