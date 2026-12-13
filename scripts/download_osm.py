"""OSM verisini resmi OSM API (map endpoint) uzerinden indirir.
Sinir kutusu ortam degiskeninden okunur: OSM_BBOX=min_lon,min_lat,max_lon,max_lat
"""
import os
import sys
import urllib.request

BBOX = os.getenv("OSM_BBOX", "-73.7015,40.6355,-73.6890,40.6440")
OUT = os.getenv("OSM_OUT", "sumo_network/osm/hewlett.osm")
URL = os.getenv("OSM_API_URL", "https://api.openstreetmap.org/api/0.6/map")
UA = os.getenv("OSM_USER_AGENT", "traffic-signal-research/0.1 (academic prototype)")


def main():
    req = urllib.request.Request(f"{URL}?bbox={BBOX}", headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=120) as r:
        body = r.read()
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "wb") as f:
        f.write(body)
    print(f"{OUT}: {len(body)} bayt")


if __name__ == "__main__":
    sys.exit(main())
