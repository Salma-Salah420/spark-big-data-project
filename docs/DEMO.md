# Demonstration and test checklist

Every test uses the saved day file unless it says otherwise, because its result is known in advance. For installation, NiFi variables and the clean slate, use the [setup and run guide](RUNBOOK.md). Commands for Kafka run in Linux or Ubuntu/WSL with `KAFKA_HOME` set; commands for Spark and file copies run in PowerShell from the clone root.

## Expected numbers

| Step | Day file `usgs-all-day.geojson` | Hour file `usgs-all-hour.geojson` |
| --- | ---: | ---: |
| Source: features in the file | 277 | 7 |
| `Filter Earthquakes`: dropped (not earthquake) | 1 explosion | 0 |
| `RouteOnAttribute`: `unmatched` (below 2.5) | 197 | 6 |
| `RouteOnAttribute`: `alert` / `normal` | 24 / 55 | 0 / 1 |
| Kafka messages and lines in the events file | 79 | 1 |
| Spark: sum of `earths` / sum of `alerts` | 79 / 24 | 1 / 0 |
| Spark: `earths` per class | light 16, minor 32, moderate 19, strong 12 | light 1 |

Kept + dropped = in: 79 + 198 = 277. Rows and messages differ (the day file gives 71 Spark rows); the sum of `earths` must equal the messages. Check the counts yourself with:

```bash
python3 spark/replay_feed.py data/usgs-all-day.geojson | wc -l
```

## Demo run (about 5 minutes)

1. Clean slate (RUNBOOK §4): fresh `quake-events` topic and no `checkpoints/quake-events`. In NiFi, empty the cache by disabling and enabling the cache server, or restart NiFi.
2. Terminal A, Kafka consumer:

   ```bash
   "$KAFKA_HOME/bin/kafka-console-consumer.sh" --bootstrap-server localhost:9092 \
     --topic quake-events --from-beginning --property print.key=true
   ```

3. Terminal B, Spark (RUNBOOK §3) with `--checkpoint checkpoints/quake-events --offsets earliest`.
4. Offline input: copy the day file into the NiFi input folder. **GetFile** picks it up within 10 seconds.

   ```powershell
   Copy-Item data/usgs-all-day.geojson quake-input/
   ```

5. Show on the canvas: 277 into `Filter Earthquakes`, 79 through `RouteOnAttribute` (24 `alert`, 55 `normal`), and provenance on `unmatched` (drop) for a small event. Show Terminal A printing 79 JSON lines, open the newest `output/events/quake-events-*.jsonl` in a text editor (79 lines, same format as Terminal A), and show the Spark table in Terminal B.
6. Manual input (next section), then the live source: start **InvokeHTTP**, show the Response queue and the new file in `captures/`.

## Manual input

**Through NiFi** (the normal path). Copy an example from `data/manual/` into `manual-input/`. **Manual Input** reads it, **Stamp Manual Time** sets the time to now, and it follows the same filters as the live feed.

```powershell
Copy-Item data/manual/valid-alert.json manual-input/
Copy-Item data/manual/rejected-small.json manual-input/
Copy-Item data/manual/rejected-explosion.json manual-input/
```

Expected: `manual-demo-001` appears in Terminal A with `"level":"ALERT"`, in a new events file, and as a `5-5.9 strong` row in the current Spark window. `manual-demo-002` ends at `RouteOnAttribute` → `unmatched`; `manual-demo-003` ends at `Filter Earthquakes` → `unmatched`. Show both in provenance. To write your own, copy `valid-alert.json`, change `id`, `mag`, `place` and the depth (third coordinate).

**Directly to Kafka** (when NiFi is stopped). Install `pip install -r tools/requirements.txt` once, then run the watcher and drop a file with one six-field JSON event per line into `manual-kafka/`:

```powershell
python tools/manual_producer.py --topic quake-events
# in a second window
Copy-Item data/manual/kafka-direct-event.jsonl manual-kafka/event-01.jsonl
```

The watcher prints `[SENT]` for valid lines and `[REJECTED]` with a reason for invalid ones (bad JSON, missing field, level other than ALERT/NORMAL, a text value for mag/time/depth). It does not apply the magnitude rules, because NiFi is the filter; type `level` consistently with `mag`. Use a new file name each time: the watcher reacts to newly created files.

**Typed in Kafka UI** (straight to Kafka). Start Kafka UI (RUNBOOK, "Kafka UI"), open http://localhost:8080 → **Topics** → `quake-events` → **Produce Message**, put the id as Key and one six-field JSON line with the current epoch milliseconds as Value. The event appears in Terminal A and in the next Spark batch. Tested on 17 December 2026 with a test topic: the typed `ui-test-004` (M 4.8, ALERT) appeared in the consumer and as a `4-4.9 moderate` row with 1 alert in Spark; a message with a text `mag` reached Kafka but Spark ignored it. Logs: [topic](../evidence/logs/kafka-ui-topic.txt), [Spark](../evidence/logs/kafka-ui-spark-all.txt).

## Spark filters

Run a second Spark query with filters next to the normal one, each with its own checkpoint (RUNBOOK §3, "Filters"). Examples on the day file:

| Command options | Sum of `earths` / `alerts` |
| --- | --- |
| (none) | 79 / 24 |
| `--level ALERT` | 24 / 24 |
| `--place Alaska` | 53 / 7 |
| `--min-mag 4 --min-depth 50` | 11 / 10 |

With `--level ALERT --place egypt`, the Kafka UI test above kept only the two Egyptian ALERT events and left out the Alaska NORMAL event ([log](../evidence/logs/kafka-ui-spark-filtered.txt)).

## Tests

| Test | Procedure | Pass when | Evidence to capture |
| --- | --- | --- | --- |
| Source | Stop **SplitJson**, Run Once on **InvokeHTTP**, then start SplitJson | Response queue shows 1 FlowFile; a file appears in `captures/` | Queue, provenance, `captures/` folder |
| Filter | Day file through **GetFile** on a clean cache | Counts match the table above | Canvas counts (In/Out over 5 min) and provenance |
| Duplicate | Copy the day file into `quake-input/` a second time within two hours | `DetectDuplicate` sends 276 to `duplicate` (the explosion is dropped before it), 0 to `non-duplicate`; Kafka stays at 79 | Provenance DROP on DetectDuplicate, consumer count |
| Kafka | Consumer from the beginning after the day file | Exactly 79 lines (`--max-messages 79` stops cleanly) | Terminal A |
| File output | Open `output/events/quake-events-*.jsonl` | One JSON event per line, same lines as Kafka | Editor screenshot |
| End-to-end | Day file, fresh topic and checkpoint | Sum of `earths` = 79, sum of `alerts` = 24 | Spark console |
| Back-pressure | Set the object threshold of **Build Event JSON → PublishKafka_2_6** to **5**. Stop **PublishKafka_2_6**, copy the day file into `quake-input/`. Then set the threshold back to 10000 and start PublishKafka (NiFi refuses the change while PublishKafka is running) | Queue reaches the threshold (it can pass 5 by one batch) and turns red; queues before **Build Event JSON** fill up; after the start, every queue drains and Kafka gets 79 | Red queue, then empty queues |
| USGS down | Stop **InvokeHTTP**, copy a saved file (from `data/` or `captures/`) into `quake-input/` | Same downstream result as live, no internet needed | Canvas with InvokeHTTP stopped |
| NiFi stopped | Stop NiFi (Ctrl+C in the `run-nifi.bat` window, or `bin/nifi.sh stop` on Linux) and check that `https://localhost:8443/nifi` no longer opens. On Windows do not only end the NiFi process: the `run-nifi.bat` window starts it again. Spark keeps running. Send `kafka-direct-event.jsonl` with the watcher | Spark prints a new `alerts` = 1 row for the current window while NiFi is down | NiFi stopped page, watcher output, Spark |
| Restart | Stop Spark (Ctrl+C) and NiFi. Send one manual Kafka event while both are down. Start Spark with the same `--checkpoint`, then NiFi | Spark does not reprint old batches; the first new batch contains only the event sent while it was down. After the NiFi restart the cache is empty, so a file replayed then is published again | Spark batch numbers before and after, the checkpoint folder |

Run the day file before any manual or live event. Those carry the current time and move Spark's 30-minute watermark forward, so Spark then ignores the older day-file events as late; Kafka and the events file still receive them.

Restart explanation: Spark stores Kafka offsets and window state in `checkpoints/quake-events`, so it resumes where it stopped. NiFi's duplicate cache lives in memory in `DistributedMapCacheServer`; after a NiFi restart, events the feed still repeats pass again and Kafka gets duplicates. The pipeline is at-least-once with de-duplication by id, not exactly-once. Spark's table does not count replayed day-file events again once newer events have moved the watermark past them.

## Suggested timing for the screen recording

| Time | On screen | What to say |
| --- | --- | --- |
| 0:00–0:20 | Title slide and team | "Earthquake Alert Router routes USGS earthquakes into ALERT and NORMAL in real time." |
| 0:20–1:00 | NiFi canvas and controller services | "NiFi splits the feed, keeps earthquakes, drops repeated IDs, drops events below 2.5, labels the rest and builds one JSON record." |
| 1:00–1:45 | Day file through GetFile, counts, Kafka consumer, events file | "277 in, 79 kept: 24 ALERT and 55 NORMAL. The same 79 lines are in Kafka and in the file NiFi wrote." |
| 1:45–2:30 | Spark output | "Spark counts events per magnitude class in 10-minute event-time windows with average depth. The earths column sums to 79." |
| 2:30–3:15 | Manual input | "A valid manual event arrives as ALERT; a 1.8 and an explosion are dropped." |
| 3:15–4:00 | Live source and a failure test | Show `captures/`, then the back-pressure or NiFi-stopped test. |

Use the observed result from the recording. If you show an earlier screenshot, introduce it as an earlier run.
