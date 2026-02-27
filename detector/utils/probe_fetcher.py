import bz2
import json
import os
import urllib.request
from datetime import datetime
from collections import defaultdict
from typing import Dict, Tuple
from pathlib import Path

_THIS_DIR = os.path.dirname(os.path.abspath(__file__))
_PROJECT_ROOT = os.path.normpath(os.path.join(_THIS_DIR, os.pardir, os.pardir))
PROBE_CACHE_DIR = Path(os.path.join(_PROJECT_ROOT, "detector", "data", "probe_cache"))

def get_probe_stats_for_date(timestamp: int) -> Tuple[Dict[str, int], Dict[str, int]]:
    """
    Fetch and parse RIPE Atlas probe data for connected probes only.

    Args:
        timestamp: Unix timestamp to fetch data for

    Returns:
        Tuple of (country_counts, asn_counts) dictionaries
    """
    PROBE_CACHE_DIR.mkdir(exist_ok=True)

    dt = datetime.fromtimestamp(timestamp)
    date_str = dt.strftime('%Y%m%d')
    year, month = dt.strftime('%Y'), dt.strftime('%m')

    url = f"https://ftp.ripe.net/ripe/atlas/probes/archive/{year}/{month}/{date_str}.json.bz2"
    cache_file = PROBE_CACHE_DIR / f"{date_str}.json"

    if not cache_file.exists():
        print(f"Downloading probe data for {date_str}...")
        with urllib.request.urlopen(url) as response:
            compressed_data = response.read()
        cache_file.write_bytes(bz2.decompress(compressed_data))

    data = json.loads(cache_file.read_text(encoding='utf-8'))

    country_counts = defaultdict(int)
    asn_counts = defaultdict(int)

    for probe in data.get('objects', []):
        if probe.get('status') != 1:  # Skip non-connected probes
            continue

        cc = probe.get('country_code')
        if cc:
            country_counts[cc] += 1

        asn_v4 = probe.get('asn_v4')
        asn_v6 = probe.get('asn_v6')

        if asn_v4 == asn_v6 and asn_v4 is not None:
            asn_counts[str(asn_v4)] += 1
        else:
            if asn_v4 is not None:
                asn_counts[f"{asn_v4}"] += 1
            if asn_v6 is not None:
                asn_counts[f"{asn_v6}"] += 1

    return dict(country_counts), dict(asn_counts)