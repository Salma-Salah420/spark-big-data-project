# Data

## Saved USGS source responses

| File | USGS feed | Generated at UTC | Events | Kept (ALERT + NORMAL) | Dropped |
| --- | --- | --- | ---: | ---: | ---: |
| `usgs-all-hour.geojson` | `all_hour` | 2026-12-07 17:43 | 7 | 1 (0 + 1) | 6 below 2.5 |
| `usgs-all-day.geojson` | `all_day` | 2026-12-02 23:16 | 277 | 79 (24 + 55) | 198: 197 below 2.5, 1 explosion |

The records and metadata are preserved as supplied in the original response. Use the day file for the filter, end-to-end and back-pressure tests: it covers both levels, the 2.5 cut-off and the non-earthquake rule. New live responses saved by NiFi go to `captures/` (ignored by Git); copy one into `quake-input/` to replay it.

## Expected Kafka messages

`expected_kafka_messages.jsonl` holds the 79 messages the NiFi flow should publish for the day file, one per line, made with:

```bash
python3 spark/replay_feed.py data/usgs-all-day.geojson > data/expected_kafka_messages.jsonl
```

NiFi may publish them in a different order. Compare counts and individual lines, for example `us6000uepy`.

## Manual input examples (`manual/`)

| File | Where to drop it | Expected result |
| --- | --- | --- |
| `valid-alert.json` | `manual-input/` (NiFi) | Published as `ALERT`, written to the events file, counted by Spark in `5-5.9 strong` |
| `rejected-small.json` | `manual-input/` (NiFi) | Dropped by `RouteOnAttribute` (`unmatched`, magnitude 1.8) |
| `rejected-explosion.json` | `manual-input/` (NiFi) | Dropped by `Filter Earthquakes` (type explosion) |
| `kafka-direct-event.jsonl` | `manual-kafka/` (`tools/manual_producer.py`, NiFi stopped) | Sent straight to Kafka as `ALERT`, counted by Spark |

`"time":"__NOW__"` is replaced with the current time (NiFi `Stamp Manual Time`, or the producer), so the event falls in a current Spark window. Change the `id` before dropping the same file again within two hours, or `DetectDuplicate` drops it as a repeat.
