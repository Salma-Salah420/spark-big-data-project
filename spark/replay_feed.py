"""Turn a saved USGS GeoJSON response into the Kafka messages NiFi would publish.

Applies the same rules as the NiFi flow, so its output is the expected result for
an offline test (and a way to feed Kafka when NiFi will not start):

  * team rule: keep only features whose properties.type is "earthquake"
  * mag >= 4.5             -> level ALERT
  * 2.5 <= mag < 4.5       -> level NORMAL
  * mag < 2.5 or no mag    -> dropped
  * an id already seen     -> dropped (DetectDuplicate)

Messages go to stdout, one JSON object per line; counts go to stderr.
"""
import argparse
import json
import sys

ALERT_MIN = 4.5
KEEP_MIN = 2.5


def event_message(feature):
    props = feature.get("properties") or {}
    coords = (feature.get("geometry") or {}).get("coordinates") or []
    mag = props.get("mag")
    level = "ALERT" if mag >= ALERT_MIN else "NORMAL"
    return {
        "id": feature.get("id"),
        "mag": mag,
        "place": props.get("place") or "",
        "time": props.get("time"),
        "depth": coords[2] if len(coords) > 2 else None,
        "level": level,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("geojson", help="Saved USGS GeoJSON file (FeatureCollection or one Feature)")
    args = parser.parse_args()
    with open(args.geojson, encoding="utf-8-sig") as source:
        data = json.load(source)

    features = data["features"] if data.get("type") == "FeatureCollection" else [data]
    seen = set()
    counts = {"in": len(features), "ALERT": 0, "NORMAL": 0, "below_2_5": 0, "not_earthquake": 0, "duplicate": 0}
    for feature in features:
        props = feature.get("properties") or {}
        if props.get("type") != "earthquake":
            counts["not_earthquake"] += 1
            continue
        if feature.get("id") in seen:
            counts["duplicate"] += 1
            continue
        seen.add(feature.get("id"))
        mag = props.get("mag")
        if mag is None or mag < KEEP_MIN:
            counts["below_2_5"] += 1
            continue
        message = event_message(feature)
        counts[message["level"]] += 1
        print(json.dumps(message, ensure_ascii=False, separators=(",", ":"), allow_nan=False))

    kept = counts["ALERT"] + counts["NORMAL"]
    dropped = counts["in"] - kept
    print(f"In {counts['in']} | kept {kept} ({counts['ALERT']} ALERT + {counts['NORMAL']} NORMAL) | "
          f"dropped {dropped} ({counts['below_2_5']} below 2.5, {counts['not_earthquake']} not earthquake, "
          f"{counts['duplicate']} duplicate)", file=sys.stderr)


if __name__ == "__main__":
    main()
