# Setup and run

## Install the runtimes

| Component | Project configuration |
| --- | --- |
| Apache NiFi | Extract [NiFi 1.28.1](https://archive.apache.org/dist/nifi/1.28.1/) and use JDK 8 or 11. Start it with `bin\run-nifi.bat` on Windows or `bin/nifi.sh start` on Linux. |
| Apache Kafka | Extract `kafka_2.13-3.9.1.tgz` from the [Kafka 3.9.1 archive](https://archive.apache.org/dist/kafka/3.9.1/) in Linux or Ubuntu/WSL2. Use JDK 17 in that shell and set `KAFKA_HOME` to the extracted directory. |
| Apache Spark | Extract [Spark 3.2.4](https://archive.apache.org/dist/spark/spark-3.2.4/) with Scala 2.12. Use JDK 8 or 11, add Spark's `bin` directory to `PATH`, and install [Python 3.10](https://www.python.org/downloads/release/python-31011/). |
| Kafka connector | Spark resolves `org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4` when launched with `--packages`. The first Spark launch needs access to the Maven repositories. |

Set `JAVA_HOME` for each runtime's shell if the machine has several JDKs. When running Spark natively on Windows, set `HADOOP_HOME` to a Hadoop native-tools installation compatible with the Spark distribution. Running Spark inside Linux or WSL uses the Bash command below and avoids the Windows native-tools setup. See the [Spark installation guide](https://archive.apache.org/dist/spark/docs/3.2.4/api/python/getting_started/install.html) and [Hadoop Windows build notes](https://cwiki.apache.org/confluence/display/HADOOP2/WindowsProblems).

## 1. Start Kafka and create the topic

In Linux or Ubuntu/WSL, open the repository root. Set `KAFKA_HOME` to the path where you extracted Kafka. This example assumes you extracted it in your Linux home directory.

```bash
export KAFKA_HOME="$HOME/kafka_2.13-3.9.1"
bash kafka/start.sh
```

The launcher initializes the single-node broker on first use and reuses `.runtime/kafka/` on subsequent runs. Leave the terminal open. If Kafka reports filesystem errors on a mounted Windows drive, clone into the WSL Linux filesystem and run the stack there.

Use a second Linux or Ubuntu/WSL shell with `KAFKA_HOME` set to the same directory.

```bash
"$KAFKA_HOME/bin/kafka-topics.sh" --create --if-not-exists \
  --topic quake-events --bootstrap-server localhost:9092 \
  --partitions 1 --replication-factor 1

"$KAFKA_HOME/bin/kafka-topics.sh" --describe --topic quake-events --bootstrap-server localhost:9092

"$KAFKA_HOME/bin/kafka-console-consumer.sh" --topic quake-events \
  --bootstrap-server localhost:9092 --from-beginning \
  --property print.key=true
```

If Kafka runs in WSL and both NiFi and Spark run in Windows, check Windows reachability with `Test-NetConnection localhost -Port 9092`. The broker must advertise an address that both applications can reach. If your broker uses a different address, change `bootstrap.servers` in the NiFi publisher and pass the same address using Spark's `--bootstrap`.

## 2. Import NiFi

1. Open your NiFi 1.28.1 canvas. A default installation uses `https://localhost:8443/nifi`. For the default single-user setup, find the generated username and password in NiFi's `logs/nifi-app.log`. Upload [the XML template](../nifi/Earthquake_Alert_Router_Final.xml), then drag a **Template** onto the canvas and choose **Earthquake Alert Router Final**. An empty process group keeps the project together.
2. In that process group's **Controller Services**, add **DistributedMapCacheServer** on port **4557** if a local server is not already listening there. Enable the server, then enable the imported **DistributedMapCacheClientService** configured for **localhost:4557**. Confirm that **DetectDuplicate** references the enabled client. Its cache key is the USGS event ID and its age-off duration is two hours.
3. Verify **PublishKafka_2_6** uses `localhost:9092` and `quake-events`. The FlowFile body is the original USGS JSON feature and the Kafka message key is its event ID.
4. Start the downstream path from **SplitJson** through **PublishKafka_2_6**. For live mode, keep **GetFile** stopped and start **InvokeHTTP**, which polls the USGS all-hour feed every minute.
5. For offline mode, stop **InvokeHTTP**. From the clone root, create `quake-input/` and copy the [hour sample](../data/usgs-all-hour.geojson) into it. Set **GetFile → Input Directory** to the absolute path to `quake-input/` as seen by NiFi. Use **Run Once** on **GetFile**. The template leaves **Keep Source File** enabled, so continuous polling can repeatedly read the same file.

## 3. Start Spark

From the repository root in Windows PowerShell, make sure Spark uses its JDK and is on PATH. The command below selects Python 3.10 with the Windows Python Launcher.

```powershell
$env:PYSPARK_PYTHON = py -3.10 -c "import sys; print(sys.executable)"
spark-submit --master "local[*]" `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4 `
  spark/quake_stream.py --bootstrap localhost:9092 --topic quake-events `
  --checkpoint checkpoints/quake-events
```

On Linux or WSL, run from the clone root with `python3.10` and `spark-submit` on `PATH`.

```bash
PYSPARK_PYTHON=python3.10 spark-submit --master 'local[*]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4 \
  spark/quake_stream.py --bootstrap localhost:9092 --topic quake-events \
  --checkpoint checkpoints/quake-events
```

Spark parses the event schema, converts the source timestamp to UTC event time, applies a 10-minute watermark, and prints updated five-minute window counts and average depth. On first use, the query reads retained records from the earliest Kafka offsets. Reuse the same checkpoint to resume. For an isolated replay, use a separate topic and a new checkpoint together.
