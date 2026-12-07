# Setup and run

## Environment

| Component | Project configuration |
| --- | --- |
| Apache NiFi | 1.28.1 on Windows. The project machine used JDK 8. The [NiFi 1.x administrator guide](https://nifi.apache.org/docs/nifi-docs/html/administration-guide.html#system_requirements) lists Java 8 and 11. Confirm the grading environment if your course handout specifies a different JDK. |
| Apache Kafka | 3.9.1 in Ubuntu/WSL2, a single broker on port 9092 |
| Apache Spark | 3.2.4, Scala 2.12, local mode on Windows |
| Spark JVM and Python | The existing Windows Spark setup uses JDK 8 and Python 3.10. Use the Spark shell's own environment when NiFi uses a separate JDK. |
| Kafka connector | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4` |

The first Spark launch may need Maven repository access to resolve the connector. Use the [NiFi archive](https://archive.apache.org/dist/nifi/1.28.1/) and [Spark archive](https://archive.apache.org/dist/spark/spark-3.2.4/) for these project versions if needed.

## 1. Start Kafka and create the topic

In Ubuntu/WSL, enter the Kafka 3.9.1 installation directory. The project machine's existing broker was configured with a persistent data directory under `~/quake-kafka`. Restart that broker with its existing configuration and leave it running.

```bash
cd ~/kafka_2.13-3.9.1
bin/kafka-server-start.sh "$HOME/quake-kafka/server.properties"
```

For a new WSL installation with no existing broker configuration or data, create a copy of the Kafka KRaft configuration with a persistent data directory. Initialize its storage once with that same configuration.

```bash
cd ~/kafka_2.13-3.9.1
mkdir -p "$HOME/quake-kafka"
sed "s|^log.dirs=.*|log.dirs=$HOME/quake-kafka/data|" \
  config/kraft/reconfig-server.properties > "$HOME/quake-kafka/server.properties"

bin/kafka-storage.sh format --standalone \
  -t "$(bin/kafka-storage.sh random-uuid)" \
  -c "$HOME/quake-kafka/server.properties"

bin/kafka-server-start.sh "$HOME/quake-kafka/server.properties"
```

Use a second Ubuntu/WSL shell in the Kafka directory.

```bash
bin/kafka-topics.sh --create --if-not-exists \
  --topic quake-events --bootstrap-server localhost:9092 \
  --partitions 1 --replication-factor 1

bin/kafka-topics.sh --describe --topic quake-events --bootstrap-server localhost:9092

bin/kafka-console-consumer.sh --topic quake-events \
  --bootstrap-server localhost:9092 --from-beginning \
  --property print.key=true
```

If Kafka runs in WSL and both NiFi and Spark run in Windows, check Windows reachability with `Test-NetConnection localhost -Port 9092`. The broker must advertise an address that both applications can reach. If your broker uses a different address, change `bootstrap.servers` in the NiFi publisher and pass the same address using Spark's `--bootstrap`.

## 2. Import NiFi

1. Open your NiFi 1.28.1 canvas. Upload [the XML template](../nifi/Earthquake_Alert_Router_Final.xml), then drag a **Template** onto the canvas and choose **Earthquake Alert Router Final**. An empty process group keeps the project together.
2. In that process group's **Controller Services**, add **DistributedMapCacheServer** on port **4557** if a local server is not already listening there. Enable the server, then enable the imported **DistributedMapCacheClientService** configured for **localhost:4557**. Confirm that **DetectDuplicate** references the enabled client. Its cache key is the USGS event ID and its age-off duration is two hours.
3. Verify **PublishKafka_2_6** uses `localhost:9092` and `quake-events`. The FlowFile body is the original USGS JSON feature and the Kafka message key is its event ID.
4. Start the downstream path from **SplitJson** through **PublishKafka_2_6**. For live mode, keep **GetFile** stopped and start **InvokeHTTP**, which polls the USGS all-hour feed every minute.
5. For offline mode, stop **InvokeHTTP**. Set **GetFile → Input Directory** to an absolute path for a dedicated input directory. The file filter expects `usgs-all-hour.geojson`. Copy the [hour sample](../data/usgs-all-hour.geojson) there and use **Run Once** on **GetFile**. The template leaves **Keep Source File** enabled, so continuous polling can repeatedly read the same file.

## 3. Start Spark

From the repository root in Windows PowerShell, make sure Spark uses its JDK and is on PATH. The command below selects Python 3.10 with the Windows Python Launcher.

```powershell
$env:PYSPARK_PYTHON = py -3.10 -c "import sys; print(sys.executable)"
spark-submit --master "local[*]" `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4 `
  spark/quake_stream.py --bootstrap localhost:9092 --topic quake-events `
  --checkpoint checkpoints/quake-events
```

Spark parses the event schema, converts the source timestamp to UTC event time, applies a 10-minute watermark, and prints updated five-minute window counts and average depth. On first use, the query reads retained records from the earliest Kafka offsets. Reuse the same checkpoint to resume. For an isolated replay, use a separate topic and a new checkpoint together.
