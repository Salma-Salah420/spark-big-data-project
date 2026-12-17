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

The launcher initializes the single-node broker on first use and reuses its data folder on subsequent runs. Leave the terminal open. The folder is `.runtime/kafka/` in the clone or, when the clone is on a mounted Windows drive (`/mnt/c/...`), `~/.earthquake-alert-router/kafka/` in WSL, because deleting a topic on a mounted drive stops the broker. Set `KAFKA_RUN_DIR` to use another folder.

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

1. Open your NiFi 1.28.1 canvas. A default installation uses `https://localhost:8443/nifi`. For the default single-user setup, find the generated username and password in NiFi's `logs/nifi-app.log`. Create an empty process group named **Earthquake Alert Router**, open it, upload [the XML template](../nifi/Earthquake_Alert_Router_v2.xml), then drag a **Template** onto the canvas and choose **Earthquake Alert Router v2**. The first version of the template is named **Earthquake Alert Router Final**; do not pick that one.
2. Set the folders. Right-click an empty part of the process group canvas, choose **Variables**, and add these four variables with absolute paths as NiFi sees them. Without a variable, the relative default under the NiFi installation folder is used.

   | Variable | Used by | Default | Suggested value |
   | --- | --- | --- | --- |
   | `quake.input.dir` | **GetFile** (saved feeds) | `./quake-input` | `<clone>\quake-input` |
   | `quake.manual.dir` | **Manual Input** | `./manual-input` | `<clone>\manual-input` |
   | `quake.output.dir` | **Write Events File** | `./output/events` | `<clone>\output\events` |
   | `quake.capture.dir` | **Save USGS Capture** | `./captures` | `<clone>\captures` |

   Create `quake-input`, `manual-input`, `output` and `captures` in the clone if they do not exist. Git ignores all four.
3. Open the process group's **Controller Services**. The template brings **DistributedMapCacheServer** (port **4557**) and **DistributedMapCacheClientService** (**localhost:4557**). Enable the server first, then the client. If another cache server already listens on 4557, delete the imported server or give it a free port and set the same port in the client. **DetectDuplicate** uses the client; its key is `${id}` and its age-off is two hours, longer than the one-hour feed, so a repeated event is always caught. The server keeps IDs in memory only (**Persistence Directory** is empty), so a NiFi restart forgets them.
4. Check **PublishKafka_2_6**: `localhost:9092`, topic `quake-events`, key `${id}`.
5. Start order: from the end back to the start. Start **Write Events File**, **Name Events File**, **Merge Events JSONL**, **PublishKafka_2_6**, **Build Event JSON**, both **Label** processors, **RouteOnAttribute**, **DetectDuplicate**, **Filter Earthquakes**, **EvaluateJsonPath**, **SplitJson**, **Stamp Manual Time**, **Save USGS Capture** and **Name USGS Capture**. Then start the input you need.

| Input | Processor | Schedule | What it reads |
| --- | --- | --- | --- |
| Live | **InvokeHTTP** | every 1 min | USGS `all_hour`; each response is also saved to `captures/` |
| Saved feed (offline fallback) | **GetFile** | every 10 sec | any `*.geojson` copied into `quake-input/`; the copy is consumed, the original stays in `data/` |
| Manual | **Manual Input** | every 5 sec | any `*.json` FeatureCollection copied into `manual-input/` |

### Flow, left to right

`InvokeHTTP` / `GetFile` / `Manual Input` → `Stamp Manual Time` (manual only) → `SplitJson` (`$.features`) → `EvaluateJsonPath` (id, mag, place, time, depth, event_type) → `Filter Earthquakes` (`event_type == earthquake`) → `DetectDuplicate` (`non-duplicate`) → `RouteOnAttribute` (`alert` = mag ≥ 4.5, `normal` = 2.5 ≤ mag < 4.5, `unmatched` auto-terminated) → `Label ALERT` / `Label NORMAL` (`level`) → `Build Event JSON` (ReplaceText) → `PublishKafka_2_6` and `Merge Events JSONL` → `Name Events File` → `Write Events File`.

`Build Event JSON` uses Evaluation Mode **Entire text**, Replacement Strategy **Always Replace** and this replacement value. `mag`, `time` and `depth` have no quotes, so they are numbers; `escapeJson()` protects quotes in place names.

```text
{"id":"${id}","mag":${mag},"place":"${place:escapeJson()}","time":${time},"depth":${depth},"level":"${level}"}
```

`Merge Events JSONL` joins the records with a newline (up to 1,000 records or 30 seconds), and `Write Events File` writes them as `quake-events-<local time>.jsonl` in `quake.output.dir`, one JSON event per line. Open the file in any text editor.

## 3. Start Spark

From the repository root in Windows PowerShell, make sure Spark uses its JDK and is on PATH. The command below selects Python 3.10 with the Windows Python Launcher.

```powershell
$env:PYSPARK_PYTHON = py -3.10 -c "import sys; print(sys.executable)"
spark-submit --master "local[*]" `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4 `
  spark/quake_stream.py --bootstrap localhost:9092 --topic quake-events `
  --checkpoint checkpoints/quake-events --offsets earliest
```

On Linux or WSL, run from the clone root with `python3.10` and `spark-submit` on `PATH`.

```bash
PYSPARK_PYTHON=python3.10 spark-submit --master 'local[*]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4 \
  spark/quake_stream.py --bootstrap localhost:9092 --topic quake-events \
  --checkpoint checkpoints/quake-events --offsets earliest
```

Spark parses the six-field JSON with an explicit schema, converts `time` (epoch milliseconds) to UTC event time, applies a 30-minute watermark, and every 10 seconds prints the updated rows of 10-minute windows: `window_start`, `window_end`, `mag_class`, `earths`, `alerts`, `avg_depth_km` and `max_mag`. Update mode can print a window again when its count changes; the last value counts. Under each table, **Total per window (all classes)** adds the classes of each changed window: `earths`, `alerts`, the highest magnitude and the count per class. On the day file it lists 56 windows that sum to 79 earths and 24 alerts. The totals are kept in the Spark driver, so after a resume they include only classes seen since the restart; start fresh (a new checkpoint) for complete totals.

| `mag` | `mag_class` |
| --- | --- |
| 6 and above | `6+ major` |
| 5 to below 6 | `5-5.9 strong` |
| 4 to below 5 | `4-4.9 moderate` |
| 3 to below 4 | `3-3.9 minor` |
| 2.5 to below 3 | `2.5-2.9 light` |

`--offsets` matters only for a new checkpoint: `earliest` replays everything retained in the topic, `latest` reads only new messages. With an existing checkpoint, Spark resumes from the stored offsets and ignores `--offsets`.

### Filters (optional)

Add any of these options to the Spark command to analyse part of the Kafka data. They are applied after parsing and before the windows; Spark prints the active filters at startup (`Filters: none (all events)` when there are none). Without options, every event is counted, as above.

| Option | Keeps events with | Example |
| --- | --- | --- |
| `--min-mag X` | `mag` ≥ X | `--min-mag 4` |
| `--max-mag X` | `mag` < X | `--max-mag 4.5` |
| `--level ALERT\|NORMAL` | that level (any case) | `--level ALERT` |
| `--place TEXT` | `place` containing the text, any case | `--place Alaska` |
| `--min-depth X` | `depth` ≥ X km | `--min-depth 50` |
| `--max-depth X` | `depth` < X km | `--max-depth 20` |

Options combine with AND. Give each filtered run its own checkpoint, so it does not mix with the state of the unfiltered query, and use `earliest` to read the whole topic:

```powershell
spark-submit --master "local[*]" `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4 `
  spark/quake_stream.py --topic quake-events --offsets earliest `
  --checkpoint checkpoints/quake-events-alaska --place Alaska
```

Results on the 79 messages of the day file (Spark 3.2.4, 17 December 2026, checked against a separate count in Python):

| Filter | Rows | Sum of `earths` | Sum of `alerts` |
| --- | --- | --- | --- |
| none | 71 | 79 | 24 |
| `--level ALERT` | 24 | 24 | 24 |
| `--place Alaska` | 49 | 53 | 7 |
| `--min-mag 4 --min-depth 50` | 11 | 11 | 10 |
| `--min-mag 3 --max-mag 4.5 --max-depth 20` | 33 | 35 | 0 |

## Kafka UI (optional)

[Kafka UI](https://github.com/kafbat/kafka-ui) (kafbat, version 1.5.1) shows the topics and messages in a browser and has a **Produce Message** form, so you can type one event by hand and watch Spark count it. It runs in Ubuntu/WSL next to Kafka and needs Java 25; Kafka keeps using Java 17.

One-time setup in Ubuntu/WSL:

```bash
sudo apt install openjdk-25-jre-headless
curl -L -o tools/kafka-ui/api-v1.5.1.jar \
  https://github.com/kafbat/kafka-ui/releases/download/v1.5.1/api-v1.5.1.jar
```

Installing Java 25 can make it Ubuntu's default `java`. Keep Java 17 as the default for Kafka with `sudo update-alternatives --config java`. The launcher calls Java 25 by its full path, so the default does not matter for Kafka UI. Git ignores the jar.

Start it after Kafka, from the clone root, and open http://localhost:8080:

```powershell
wsl -d Ubuntu-24.04 -- bash tools/kafka-ui/start-kafka-ui.sh
```

To send an event: **Topics** → `quake-events` → **Produce Message**. Leave the Key and Value Serde as `String`, type the event id as **Key**, and paste one six-field JSON line as **Value**. `time` must be epoch milliseconds; print the current value in PowerShell with:

```powershell
[DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
```

```json
{"id":"ui-demo-001","mag":5.1,"place":"Typed in Kafka UI, 30 km E of Cairo, Egypt","time":1797516947546,"depth":15.0,"level":"ALERT"}
```

Replace the `time` with the value you printed. A message typed here goes straight to Kafka: NiFi does not check it, so type `level` consistently with `mag` (ALERT for 4.5 and above, NORMAL for 2.5 to below 4.5). Spark ignores a message whose fields do not match the schema (for example a text `mag`) and an event older than its 30-minute watermark. Stop Kafka UI with Ctrl+C.

## 4. Clean slate

Messages from the first version of the flow (the raw USGS feature) do not fit the new schema; Spark drops them as invalid. Before the first run of this version, or whenever you want to reproduce the expected counts, delete the topic and the checkpoint together and create the topic again.

```bash
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server localhost:9092 --delete --topic quake-events
"$KAFKA_HOME/bin/kafka-topics.sh" --create --topic quake-events \
  --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

```powershell
Remove-Item -Recurse -Force checkpoints/quake-events -ErrorAction SilentlyContinue
```

## Versions

The course handout lists JDK 21. This project runs NiFi 1.28.1 and Spark 3.2.4 on JDK 8 or 11, and Kafka 3.9.1 on JDK 17, as in the table above. Record the versions you actually used (`java -version`, `spark-submit --version`) in the presentation.
