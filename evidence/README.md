# Test evidence

The captures are from project tests on 3 and 7 December 2026. The [demo checklist](../docs/DEMO.md) gives the steps to reproduce them.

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

The recording is pending. For the new recorded run, use the real saved USGS sample and a fresh Kafka topic. A combined NiFi and Spark restart using the submitted script can be recorded separately.
