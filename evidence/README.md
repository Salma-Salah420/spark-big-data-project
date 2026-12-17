# Test evidence

The captures are from project tests on 3 and 7 December 2026, with the **first version** of the flow. That version published the raw USGS feature, kept events below 2.5 as LOW, and had no UpdateAttribute, ReplaceText or PutFile. Screenshots 01 to 18 therefore show the old message format and classes; 20 and later show the current version. The [demo checklist](../docs/DEMO.md) gives the steps for the current version.

## Tests of the current version

| Test | Status |
| --- | --- |
| Running canvas with the new processors and both cache services | Done: [running canvas](screenshots/22-running-canvas-v2.jpg) after two copies of the day file (552 into DetectDuplicate, 276 out, 24 ALERT and 55 NORMAL; the input and publishing ends are outside the picture) and [cache services enabled](screenshots/23-cache-services-v2.jpg) |
| Filter counts on the day file (277 in, 79 kept, 198 dropped) | Passed: 277 in, 79 kept (24 ALERT, 55 NORMAL), 198 dropped. [Screenshot](screenshots/22-running-canvas-v2.jpg) |
| Kafka consumer showing the six-field JSON (79 lines) | Passed: [79 messages](logs/kafka-day-file.txt) |
| Events file written by PutFile | Passed: [79 lines](logs/events-file-day.jsonl), the same as Kafka |
| Spark table with `mag_class`, sum of `earths` = 79 | Passed: [batch 0 and 1](logs/spark-run1.txt), 71 rows, 79 `earths`, 24 `alerts` |
| Manual input: one valid, two rejected | Passed: 1 ALERT published, the 1.8 and the explosion dropped. Spark batch 2 in the same log |
| Back-pressure with threshold 5 before PublishKafka_2_6 | Passed: [red queue at 5](screenshots/20-back-pressure-threshold-5.jpg), then all 79 events reached Kafka |
| NiFi stopped, manual Kafka event reaches Spark | Passed with the NiFi service shut down: [producer](logs/restart-producer.txt), [Spark batch 12](logs/restart-spark-before.txt). Batch 10 in that log is an earlier event, sent while NiFi was still starting |
| Restart with the same checkpoint | Passed: [Spark resumed at batch 14](logs/restart-spark-after.txt) with only the event sent while both were down. After the NiFi restart the cache was empty, so the day file was published again ([Kafka](logs/restart-kafka.txt), 168 to 247, the same 79 ids); a second copy added 0 |

## Console screenshots of the current version, 17 December 2026

From a new run on a fresh topic and checkpoint: the day file, then one live request, then the manual examples. Kafka held 81 messages: the 79 of the day file, one live event (`aka2026ywicuz`, M 3.3) and `manual-demo-001`.

| Screenshot | What it shows |
| --- | --- |
| [Topic commands](screenshots/26-topic-create-commands.png) | Deleting and creating `quake-events`, clearing the checkpoint and copying the day file into `quake-input/`. |
| [Kafka consumer](screenshots/25-kafka-consumer-v2.png) | The end of the consumer output in the six-field format. The last two lines are the live event and the manual event. |
| [Spark console](screenshots/24-spark-console-v2.png) | The end of the day-file table, then the manual event in batch 3 (`5-5.9 strong`, 1 alert, 25.0 km). Batches 2 and 4 are empty because they only move the watermark. |

## Kafka UI and Spark filters, 17 December 2026

Run on a separate test topic, `quake-ui-test`, deleted afterwards; `quake-events` was not changed.

| Log | Observed |
| --- | --- |
| [Topic contents](logs/kafka-ui-topic.txt) | Messages sent from Kafka UI 1.5.1, the last one typed in the Produce Message form. The first three have an empty value (sent with a wrong API field) and are ignored by Spark. |
| [Spark, no filter](logs/kafka-ui-spark-all.txt) | The Egypt ALERT (5.4) and the Alaska NORMAL (3.1) were counted; the message with `"mag":"big"` was ignored; the typed M 4.8 appeared in a later batch. |
| [Spark, `--level ALERT --place egypt`](logs/kafka-ui-spark-filtered.txt) | Only the two Egyptian ALERT events were counted. |

Save new captures as `evidence/screenshots/2x-<test>.png` and add them here.

## Findings from the run of 16 December 2026

- **First attempt gave 78 messages instead of 79.** The first Kafka connection took longer than the 5-second `max.block.ms`, so PublishKafka sent 6 events to `failure`; 5 of them had still reached Kafka and 1 was lost. The template now waits 60 seconds (`max.block.ms`) and 30 seconds for the acknowledgement. The repeat gave 79. Logs: [first attempt](logs/first-attempt/).
- **Events were split over three files.** Merge Events JSONL now has a minimum of 1000 records, so it waits for its 30-second limit and writes one file.
- **Live run:** [12 features](logs/usgs-all-hour-20261216-233145.geojson), 4 published ([Kafka](logs/kafka-after-live.txt), last 4 lines; [NiFi counts](screenshots/21-live-run-counts-v2.jpg), taken after the flow was stopped). Spark counted 3. The fourth, M 4.9 at 20:49 UTC, was older than the 30-minute watermark.

## Spark and Kafka precheck, 16 December 2026

Run with Kafka 3.9.1 and Spark 3.2.4 on a separate topic, `quake-precheck`, without NiFi. It does not replace the end-to-end tests above.

| Log | Observed |
| --- | --- |
| [Spark, first run](logs/precheck-spark-run1.txt) | The 79 expected messages gave 71 rows: 79 `earths`, 24 `alerts` (light 16, minor 32, moderate 19, strong 12). The manual event then appeared in batch 2. |
| [Manual producer](logs/precheck-producer.txt) | 1 event sent; 1 event with a text `mag` rejected. |
| [Spark, restart](logs/precheck-spark-run2.txt) | Same checkpoint after a forced stop: resumed at batch 4 and printed only the event sent while Spark was down. |

If you have a local copy of the full demo, you can keep it at `evidence/earthquake-alert-router-demo.mp4`. Git ignores this file.

## Source and NiFi

| Screenshot | What it shows |
| --- | --- |
| [Running canvas](screenshots/01-nifi-running-canvas.jpg) | The live NiFi flow and publication path. The offline GetFile input is stopped. |
| [Enabled cache services](screenshots/02-cache-services-enabled.jpg) | The distributed cache client and local cache server are enabled. |
| [Live source queue](screenshots/03-source-response-queue.png) | The InvokeHTTP Response queue holds one FlowFile while SplitJson is stopped. |
| [Filter and full queue](screenshots/04-filter-match-and-back-pressure.png) | Two records entered Filter Earthquakes and one reached the red accepted queue while DetectDuplicate was paused. |
| [Duplicate provenance](screenshots/05-duplicate-provenance.jpg) | NiFi provenance records a drop on the DetectDuplicate processor's duplicate relationship. |
| [Back-pressure threshold](screenshots/10-back-pressure-threshold.png) | The test queue threshold is one FlowFile. |
| [Saved USGS source](screenshots/11-usgs-hour-snapshot.jpg) | The public USGS URL used to save the real hour snapshot and its metadata count of seven. |
| [Non-earthquake provenance](screenshots/12-nifi-filter-drop-provenance.jpg) | The event-type filter dropped a quarry-blast test record. |
| [Queue after resume](screenshots/13-nifi-queue-resumed.jpg) | DetectDuplicate is running again and the previously full accepted queue is empty. Two FlowFiles are queued further downstream while publishing is stopped. |
| [Offline NiFi input](screenshots/14-nifi-offline-getfile.jpg) | GetFile read one saved response and SplitJson emitted seven features. The publisher's queue already contains other records. |

## Kafka and Spark

| Screenshot | What it shows |
| --- | --- |
| [Kafka topic](screenshots/06-kafka-topic.jpg) | Creation and description of the `quake-events` topic with one partition and replication factor one. |
| [Kafka consumer](screenshots/07-kafka-usgs-event.png) | The consumer printed one original USGS GeoJSON feature. |
| [Offline sample in Spark](screenshots/08-spark-offline-sample.jpg) | Batch 1 shows the seven expected hour-sample rows by window, class and depth, alongside two other rows from the shared topic. |
| [Spark checkpoint restart](screenshots/09-spark-checkpoint-restart.png) | An earlier interactive Spark run restarted from the same checkpoint and reported the same query ID and a new run ID. |
| [Live NiFi and Spark](screenshots/15-live-nifi-and-spark.jpg) | The running NiFi canvas appears beside Spark Structured Streaming output with UTC counts and average depth. |

## Direct Kafka smoke test

| Screenshot | What it shows |
| --- | --- |
| [NiFi stopped](screenshots/16-nifi-stop-evidence.jpg) | NiFi acknowledged a stop at 21:52 EET, and the browser could not communicate with the service. |
| [Direct Kafka producer](screenshots/17-direct-kafka-producer-test.jpg) | A manually supplied synthetic event with magnitude 5.2 and depth 25 km was sent directly to Kafka. |
| [Spark output](screenshots/18-direct-kafka-spark-output.jpg) | A HIGH row with count 1 and average depth 25 km appears in the 19:55–20:00 UTC window, consistent with the direct test event. |
