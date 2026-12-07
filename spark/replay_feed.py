"""Print one compact Kafka message for each earthquake in a saved USGS response."""
import argparse
import json
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("geojson", help="Saved USGS GeoJSON file")
    args = parser.parse_args()
    with open(args.geojson, encoding="utf-8-sig") as source:
        data = json.load(source)

    features = data["features"] if data["type"] == "FeatureCollection" else [data]
    count = 0
    for feature in features:
        if feature.get("properties", {}).get("type") == "earthquake":
            print(json.dumps(feature, separators=(",", ":"), allow_nan=False))
            count += 1
    print(f"Prepared {count} earthquake records for Kafka", file=sys.stderr)


if __name__ == "__main__":
    main()
