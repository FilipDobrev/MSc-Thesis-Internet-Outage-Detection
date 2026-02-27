import gzip
import json
import os
import time
from datetime import datetime
import matplotlib.pyplot as plt
import requests
from typing import List, Dict, Optional, Any, Tuple, Set
import re
from collections import defaultdict, Counter
from pathlib import Path

from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

_THIS_DIR = os.path.dirname(os.path.abspath(__file__))
_PROJECT_ROOT = os.path.normpath(os.path.join(_THIS_DIR, os.pardir, os.pardir))
_DATA_DIR = os.path.join(_PROJECT_ROOT, "detector", "data")
_OUTPUT_DIR = os.path.join(_PROJECT_ROOT, "detector", "output")

# Easily changeable variable: how many times a date can appear globally before being removed
MAX_OCCURRENCES = 5
PROBE_REQUEST_DELAY = 0.5  # seconds between probe metadata calls
RIPE_API_BASE = "https://atlas.ripe.net/api/v2/measurements"



def fetch_measurement_results(msm_id, start_time, end_time, max_retries=10, pause_seconds=5):
    url = f"https://atlas.ripe.net/api/v2/measurements/{msm_id}/results/?start={start_time}&stop={end_time}"
    attempt = 0

    while attempt < max_retries:
        try:
            print(f"Fetching ({msm_id})...")
            print(url)
            response = requests.get(url, timeout=300)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            print(f"Error: {e} — retrying ({attempt + 1}/{max_retries})")
            time.sleep(pause_seconds)
            attempt += 1

    raise RuntimeError(f"Failed to fetch measurement {msm_id} after {max_retries} retries.")



def save_results_as_gzip(results: List[Dict], output_path: str):
    """
    Save measurement results to a gzip-compressed JSON file.
    """
    with gzip.open(output_path, 'wt', encoding='utf-8') as f:
        json.dump(results, f)


def load_results_from_gzip(file_path: str) -> List[Dict]:
    """
    Load measurement results from a gzip-compressed JSON file.
    """
    with gzip.open(file_path, 'rt', encoding='utf-8') as f:
        return json.loads(f.read())

def load_probe_country_map(path: str):
    with open(path, 'r', encoding='utf-8') as f:
        return json.loads(f.read())

def fetch_probe_country(prb_id: int, cache: Dict[int, str]) -> str:
    """
    Lookup the country code for a given probe, with in-memory caching.
    """
    if prb_id in cache:
        return cache[prb_id]

    url = f"https://atlas.ripe.net/api/v2/probes/{prb_id}/"
    resp = requests.get(url)
    resp.raise_for_status()
    country = resp.json().get("country_code", "XX")
    cache[prb_id] = country

    time.sleep(PROBE_REQUEST_DELAY)
    return country

def enrich_with_country(events: List[Dict], country_map: Dict[str, str]) -> None:
    for ev in events:
        prb_id = str(ev["prb_id"])
        ev["country_code"] = country_map.get(prb_id, "XX")

def enrich_with_probe_info(events: List[Dict], probe_map: Dict[str, Dict]) -> None:
    """
    Adds 'country' and 'asn' info to each event based on its prb_id.
    If prb_id is not found in probe_map, defaults to 'XX' for country and -1 for asn.
    """
    for ev in events:
        prb_id = str(ev["prb_id"])
        probe_info = probe_map.get(prb_id, {"country": "XX", "asn": -1})
        ev["country"] = probe_info["country"]
        ev["asn"] = probe_info["asn"]


def group_by(events: List[Dict], key: str) -> Dict[str, List[Dict]]:
    """
    Bucket events by the given key (e.g. 'asn' or 'country_code').
    """
    buckets: Dict[str, List[Dict]] = defaultdict(list)
    for ev in events:
        buckets[str(ev.get(key, "unknown"))].append(ev)
    return buckets



def parse_outages(file_path: str, output_file: str):
    # Regex to capture start date
    date_pattern = re.compile(r"from (\d{4}-\d{2}-\d{2}) \d{2}:\d{2}:\d{2} UTC")

    country_lines = defaultdict(list)  # {country: [(date, line)]}
    all_dates = []  # global collection for frequency

    current_country = None

    with open(file_path, "r", encoding="utf-8") as f:
        for line in f:
            raw_line = line.rstrip("\n")
            if not raw_line.strip():
                continue

            # Detect country header like "AE:"
            if re.match(r"^[A-Z]{2}:$", raw_line.strip()):
                current_country = raw_line[:-1]
                continue

            # Match outage line
            match = date_pattern.search(raw_line)
            if match and current_country:
                date = match.group(1)
                country_lines[current_country].append((date, raw_line))
                all_dates.append(date)

    # Count global occurrences
    date_counts = Counter(all_dates)

    # Filter out lines where date exceeds threshold
    filtered_country_lines = {
        country: [line for (d, line) in lines if date_counts[d] <= MAX_OCCURRENCES]
        for country, lines in country_lines.items()
    }

    # Write results to output file
    with open(output_file, "w", encoding="utf-8") as out:
        for country, lines in filtered_country_lines.items():
            if lines:
                out.write(f"{country}:\n")
                for line in lines:
                    out.write(f"{line}\n")  # extra newline after each entry


def filter_outages_if_repeated_threshold(input_file, output_file, threshold=5):
    """
    Remove country outages that occur on the same date in more than `threshold` countries.
    Supports lines like:
      Country AR | 2025-06-19 05:17:09–2025-06-19 05:43:13 UTC | ...
    ASN outages (after '=== ASN-Level Outages ===') are preserved as-is.
    """
    date_pattern = re.compile(r"(\d{4}-\d{2}-\d{2})")  # match YYYY-MM-DD
    country_pattern = re.compile(r"Country\s+([A-Z]{2})\b", re.IGNORECASE)

    # Read file and split into country + ASN sections
    with open(input_file, "r", encoding="utf-8") as f:
        content = f.read().splitlines(keepends=True)

    if "=== ASN-Level Outages ===\n" in content:
        split_index = content.index("=== ASN-Level Outages ===\n")
        country_lines = content[:split_index]
        asn_lines = content[split_index:]  # keep as-is
    else:
        country_lines = content
        asn_lines = []

    # First pass: count dates across countries
    date_counts = defaultdict(set)
    for line in country_lines:
        if not line.strip():
            continue
        m_country = country_pattern.search(line)
        m_date = date_pattern.search(line)
        if m_country and m_date:
            country = m_country.group(1).upper()
            outage_date = m_date.group(1)
            date_counts[outage_date].add(country)

    # Dates that exceed threshold
    bad_dates = {d for d, countries in date_counts.items() if len(countries) > threshold}

    # Second pass: filter outages per country
    filtered = defaultdict(list)
    for line in country_lines:
        if not line.strip():
            continue
        m_country = country_pattern.search(line)
        m_date = date_pattern.search(line)
        # Keep only well-formed country outage lines; skip others (headers/garbage)
        if not m_country or not m_date:
            continue
        country = m_country.group(1).upper()
        if country == "XX":
            continue
        outage_date = m_date.group(1)
        if outage_date in bad_dates:
            continue  # skip outage
        filtered[country].append(line)

    # Write results grouped by country, then append ASN section unchanged
    with open(output_file, "w", encoding="utf-8") as out:
        for country in sorted(filtered.keys()):
            outages = filtered[country]
            if not outages:
                continue
            out.write(f"{country}:\n")
            out.writelines(outages)
            out.write("\n")  # blank line between countries

        if asn_lines:
            out.writelines(asn_lines)


MIN_DURATION_THRESHOLD = 240  # 4 minutes


def filter_outages_by_duration(input_path: str, output_path: str, min_duration_sec: int = 240):
    """
    Filter outage report entries based on minimum duration threshold.

    Expected format:
    Country XX | YYYY-MM-DD HH:MM:SS–YYYY-MM-DD HH:MM:SS UTC | Dur: H:MM:SS | Peak: ...

    Args:
        input_path: Path to input outage report
        output_path: Path to filtered output file
        min_duration_sec: Minimum duration in seconds (default: 240s / 4 minutes)
    """

    def parse_duration_to_seconds(duration_str: str) -> int:
        """
        Parse duration string to total seconds.
        Supports formats: "H:MM:SS" or "D day(s), H:MM:SS"
        """
        # Try format with days: "14:45:13" or "2 days, 3:45:12"
        match = re.match(r'(?:(\d+) days?, )?(\d+):(\d+):(\d+)', duration_str)
        if not match:
            return 0

        days = int(match.group(1) or 0)
        hours = int(match.group(2))
        minutes = int(match.group(3))
        seconds = int(match.group(4))

        return days * 86400 + hours * 3600 + minutes * 60 + seconds

    with open(input_path, 'r', encoding='utf-8') as infile, \
            open(output_path, 'w', encoding='utf-8') as outfile:

        for line in infile:
            line = line.strip()
            if not line:
                continue

            # Extract duration using regex: | Dur: H:MM:SS |
            dur_match = re.search(r'\| Dur: ([^|]+) \|', line)
            if not dur_match:
                # Keep lines without duration info (e.g., headers)
                outfile.write('\n' + line + '\n')
                continue

            duration_str = dur_match.group(1).strip()
            duration_sec = parse_duration_to_seconds(duration_str)

            # Only write entries meeting minimum duration threshold
            if duration_sec >= min_duration_sec:
                outfile.write(line + '\n')

    print(f"Filtered outages (>= {min_duration_sec}s) written to {output_path}")


def fetch_and_save_all_probes_raw(output_path: str, compress: bool = False):
    """
    Fetch all probe objects from RIPE Atlas and save the raw data to `output_path`.
    If `compress` is True the output is written as gzip-compressed JSON.
    """
    url = "https://atlas.ripe.net/api/v2/probes/"
    params = {"page": 1}
    all_probes = []

    while True:
        resp = requests.get(url, params=params)
        resp.raise_for_status()
        data = resp.json()
        all_probes.extend(data.get("results", []))
        if not data.get("next"):
            break
        params["page"] += 1

    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    if compress:
        with gzip.open(output_path, "wt", encoding="utf-8") as f:
            json.dump(all_probes, f, indent=2)
    else:
        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(all_probes, f, indent=2)

def fetch_and_save_all_probes_map(output_path: str, field: str = "country_code"):
    """
    Fetch all probes from RIPE Atlas, create country map, and save as JSON.
    """
    url = "https://atlas.ripe.net/api/v2/probes/"
    params = {"status": 1, "page": 1}
    country_map = {}
    while True:
        response = requests.get(url, params=params)
        response.raise_for_status()
        data = response.json()
        for probe in data["results"]:
            prb_id = probe["id"]
            country = probe.get(field, "ZZ")
            country_map[prb_id] = country
        if not data.get("next"):
            break
        params["page"] += 1

    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(country_map, f, indent=2)



def read_outages(tmp_path):
    outages = defaultdict(list)
    with open(tmp_path, "r", encoding="utf-8") as f:
        for line in f:
            entry = json.loads(line)
            outages[entry["key"]].append(entry["outage"])
    return outages

def load_probe_locations(json_path):
    with open(json_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    probe_locations = {}
    for obj in data["objects"]:
        probe_id = int(obj["id"])
        probe_locations[probe_id] = {
            "latitude": obj.get("latitude"),
            "longitude": obj.get("longitude"),
            "country_code": obj.get("country_code")
        }
    return probe_locations


URL = "https://atlas.ripe.net/api/v2/measurements/?sort=-id&tags=anchoring&page=1&page_size=100&type=ping&af=4"

SAVE_PATH = os.path.join(_DATA_DIR, "mesh_measurements.json")

def get_mesh_pings(url=URL):
    keep_fields = ["id", "start_time", "description", "target", "target_asn", "target_ip", "tags"]
    results = []

    while url:
        resp = requests.get(url)
        data = resp.json()
        for m in data.get("results", []):
            if "mesh" in m.get("tags", []):
                filtered = {k: m.get(k) for k in keep_fields}
                results.append(filtered)
        url = data.get("next")
    return results

def save_mesh_measurements():
    mesh_measurements = get_mesh_pings()
    os.makedirs(os.path.dirname(SAVE_PATH), exist_ok=True)
    with open(SAVE_PATH, "w", encoding="utf-8") as f:
        json.dump(mesh_measurements, f, indent=2)
    print(f"Saved {len(mesh_measurements)} mesh measurements to {SAVE_PATH}")

def map_at_timestamp_from_all_raw(ts: int, field: str) -> Dict[str, str]:
    """
    Load probe objects from `json_path` (expects the list saved by fetch_and_save_all_probes_raw)
    and return {probe_id: country_code} for probes where first_connected < ts and last_connected < ts.
    """
    json_path = os.path.join(_DATA_DIR, "all_raw.json")

    with open(json_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    # support either a top-level list or an object with 'results' / 'objects'
    if isinstance(data, dict):
        probes = data.get("results") or data.get("objects") or []
    else:
        probes = data

    result: Dict[str, str] = {}
    for p in probes:
        try:
            pid = p.get("id")
            fc = p.get("first_connected")
            lc = p.get("last_connected")
            if fc is None or lc is None:
                continue
            if int(fc) < int(ts) and int(lc) > int(ts):
                cc = p.get(field) or p.get("country") or "XX"
                result[pid] = cc
        except (TypeError, ValueError):
            continue

    return result

def create_probe_map(input_path: Path, output_path: Path) -> None:
    """
    Read probes from input_path and write a JSON map of:
      { "<probe_id>": {"country": <country_code_or_null>, "asn": <asn_or_null>} }
    """
    with input_path.open("r", encoding="utf-8") as f:
        data = json.load(f)

    # normalize to a list of probe objects
    if isinstance(data, dict):
        probes: List[Dict[str, Any]] = (
            data.get("results")
            or data.get("objects")
            or data.get("probes")
            or [v for v in data.values() if isinstance(v, dict)]
        )
        # if still not a list, try to treat the dict as a single probe
        if probes is None:
            probes = [data]
    elif isinstance(data, list):
        probes = data
    else:
        probes = []

    out: Dict[str, Dict[str, Optional[int]]] = {}
    for p in probes:
        if not isinstance(p, dict):
            continue
        pid = p.get("id") or p.get("probe_id")
        if pid is None:
            continue

        country = p.get("country_code") or p.get("country") or None

        asn = p.get("asn_v4")
        if asn is None:
            asn = p.get("asn") or p.get("asn_v4") or p.get("asn_v6") or None
        # normalize ASN to int if possible
        try:
            asn = int(asn) if asn is not None else None
        except (ValueError, TypeError):
            asn = None

        out[str(pid)] = {"country": country, "asn": asn}

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=2)


def count_probes_from_country(
        all_raw_path: str,
        country_code: str,
        ts: int,
        asn_version: str = "asn_v4",
) -> int:
    """
    Load probes from all_raw.json and count those matching the given country_code
    that were connected at timestamp `ts` (first_connected < ts < last_connected).
    Optionally filter by ASN presence (non-null) for IPv4 or IPv6.

    Args:
        all_raw_path: Path to all_raw.json
        country_code: Country code to filter by (e.g., "BY", "XX")
        ts: Unix timestamp to check probe connectivity
        asn_version: "asn_v4" or "asn_v6" - only count probes with null ASN for this version
    """
    with open(all_raw_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    # normalize to a list of probe objects
    if isinstance(data, dict):
        probes = data.get("results") or data.get("objects") or data.get("probes") or [v for v in data.values() if isinstance(v, dict)]
        if probes is None:
            probes = [data]
    elif isinstance(data, list):
        probes = data
    else:
        probes = []

    count = 0
    for p in probes:
        if not isinstance(p, dict):
            continue

        # Check timestamp connectivity
        fc = p.get("first_connected")
        lc = p.get("last_connected")
        if fc is None or lc is None:
            continue
        try:
            if not (int(fc) < int(ts) < int(lc)):
                continue
        except (TypeError, ValueError):
            continue

        # Check country
        country = p.get("country_code") or p.get("country")
        if country != country_code:
            continue

        # Check ASN is null
        # if p.get(asn_version) is not None:
        #     continue

        count += 1

    print(count)
    return count

def count_countries_from_probe_ids(
    probe_ids: Set[int],
    country_map_path: str = os.path.join(_DATA_DIR, "probe_country_map_total.json"),
    top_x: Optional[int] = 1000
) -> None:
    """
    Count and print countries from a list of probe IDs.

    Args:
        probe_ids: List of probe IDs to analyze
        country_map_path: Path to the probe country map JSON file (defaults to probe_country_map_total.json)
        top_x: Limit output to top X countries (None for all)
    """
    with open(country_map_path, 'r', encoding='utf-8') as f:
        country_map = json.load(f)

    country_counter = Counter()
    for probe_id in probe_ids:
        country = country_map.get(str(probe_id), "XX")
        country_counter[country] += 1

    total = len(probe_ids)
    print(f"Total probes: {total}")

    most_common = country_counter.most_common(top_x)
    for country, count in most_common:
        print(f"{country}: {count}")


def compare_and_rank_country_increases(
        before_counts: str,
        after_counts: str,
        top_x: Optional[int] = None
) -> None:
    """
    Compare two country count lists and rank by relative increase.

    Args:
        before_counts: String like "DE: 149 US: 85 PH: 84..."
        after_counts: String like "DE: 200 US: 90..."
        top_x: Limit output to top X countries (None for all)
    """

    def parse_counts(count_str: str) -> Dict[str, int]:
        """Parse 'DE: 149 US: 85' format into dict."""
        counts = {}
        pairs = count_str.strip().split()
        for i in range(0, len(pairs), 2):
            if i + 1 < len(pairs):
                country = pairs[i].rstrip(':')
                count = int(pairs[i + 1])
                counts[country] = count
        return counts

    before_dict = parse_counts(before_counts)
    after_dict = parse_counts(after_counts)

    # Get all unique countries
    all_countries = set(before_dict.keys()) | set(after_dict.keys())

    # Calculate metrics for each country
    country_metrics = []
    for country in all_countries:
        before = before_dict.get(country, 0)
        after = after_dict.get(country, 0)

        absolute_increase = after - before

        # Relative increase (handle division by zero)
        if before > 0:
            relative_increase = (after - before) / before
        else:
            relative_increase = float('inf') if after > 0 else 0.0

        # Combined score: weights both absolute and relative change
        # Using geometric mean of normalized values
        if before > 0 and absolute_increase > 0:
            # Normalize: absolute impact + relative impact
            combined_score = absolute_increase * (1 + relative_increase)
        else:
            combined_score = absolute_increase

        country_metrics.append({
            'country': country,
            'before': before,
            'after': after,
            'absolute_increase': absolute_increase,
            'relative_increase': relative_increase,
            'combined_score': combined_score
        })

    # Sort by combined score (descending)
    country_metrics.sort(key=lambda x: x['combined_score'], reverse=True)

    # Limit to top_x if specified
    if top_x is not None:
        country_metrics = country_metrics[:top_x]

    # Print results
    print(f"\nCountry ranking by relative increase (before → after):")
    print(f"{'Country':<8} {'Before':<8} {'After':<8} {'Abs Δ':<8} {'Rel Δ':<12} {'Score':<10}")
    print("-" * 70)

    for metric in country_metrics:
        rel_str = f"{metric['relative_increase']:.1%}" if metric['relative_increase'] != float('inf') else "NEW"
        print(f"{metric['country']:<8} {metric['before']:<8} {metric['after']:<8} "
              f"{metric['absolute_increase']:<8} {rel_str:<12} {metric['combined_score']:<10.1f}")


def rank_countries_from_probe_ids(
        probe_ids: List[int],
        timestamp: int,
        top_n: Optional[int] = None
) -> None:
    """
    Rank countries by occurrence from a list of probe IDs at a given timestamp.

    Args:
        probe_ids: List of probe IDs to analyze
        timestamp: Unix timestamp for probe filtering
        top_n: Limit output to top N countries (None for all)
    """
    country_map = map_at_timestamp_from_all_raw(timestamp, "country_code")
    print(country_map[28418])

    country_counter = Counter()
    for pid in probe_ids:
        country = country_map.get(pid, "XX")
        country_counter[country] += 1

    print(f"Total probes: {len(probe_ids)}")
    print(f"\nCountry ranking:")

    for country, count in country_counter.most_common(top_n):
        print(f"{country}: {count}")

if __name__ == "__main__":
    _LTA_DIR = os.path.join(_OUTPUT_DIR, "ConnectDisconnect", "LongTermAnalysis")

    url_a = "https://atlas.ripe.net/api/v2/measurements/10309/results/?start=1762122526&stop=1762144126"
    url_b = "https://atlas.ripe.net/api/v2/measurements/7000/results/?start=1762122526&stop=1762144126"
    output_path = os.path.join(_DATA_DIR, "testing.json")
    # compare_measurements(url_a, url_b)
    input_file = os.path.join(_LTA_DIR, "outages_report.txt")
    output_file = os.path.join(_LTA_DIR, "outages_report_filtered.txt")
    before = "US: 89 DE: 83 PH: 84 XX: 62 FR: 54 NL: 35 GB: 27 RU: 26 GR: 22 IN: 22 IT: 19 JP: 18 CA: 17 CH: 13 AT: 12 AU: 11 ID: 10 BY: 10 FI: 9 ZA: 9 NZ: 9 SG: 9 PL: 8 ES: 8 DK: 8 HR: 6 CN: 6 IR: 6 CZ: 6 IE: 5 UA: 5 AR: 5 SE: 5 TW: 5 TH: 4 RO: 4 NO: 4 PT: 4 VN: 4 TR: 3 VE: 3 KZ: 3 MX: 3 BG: 3 MY: 3 BD: 2 SI: 2 PF: 2 AO: 2 RS: 2 CO: 2 HN: 2 AE: 2 BR: 2 SK: 2 BT: 2 DJ: 2 RE: 2 IL: 2 EG: 2 TZ: 1 LK: 1 UY: 1 MA: 1 KW: 1 AL: 1 ME: 1 LU: 1 LV: 1 HK: 1 KI: 1 BE: 1 MD: 1 PE: 1 GH: 1 HU: 1 CR: 1 DO: 1 TG: 1 PA: 1 CL: 1 TD: 1 PY: 1 NG: 1 AM: 1 PR: 1 MM: 1 KR: 1"
    after = "DE: 212 XX: 115 US: 112 NL: 99 FR: 90 GB: 90 PH: 81 CH: 47 BE: 42 IT: 41 RU: 41 CZ: 39 CA: 35 GR: 27 IN: 23 AT: 23 PL: 22 SE: 21 FI: 16 JP: 15 UA: 15 ID: 13 DK: 12 RO: 11 NO: 11 IE: 10 AU: 10 ZA: 10 BY: 10 ES: 9 SG: 9 NZ: 9 BG: 9 SK: 8 LU: 7 CN: 7 HR: 6 AR: 6 IR: 6 BR: 6 RS: 6 KZ: 6 TH: 5 SI: 5 TR: 5 HU: 5 PT: 4 LV: 4 AE: 4 VN: 4 TW: 4 PY: 3 MY: 3 LT: 3 VE: 3 MD: 3 UY: 2 BD: 2 AL: 2 AO: 2 CO: 2 MX: 2 BT: 2 IL: 2 RE: 2 PF: 2 HN: 2 AF: 2 DJ: 2 EG: 2 MA: 1 KW: 1 JO: 1 KI: 1 GH: 1 CR: 1 DO: 1 AX: 1 NG: 1 KR: 1 TZ: 1 LK: 1 ME: 1 HK: 1 EE: 1 IS: 1 PE: 1 PK: 1 MK: 1 TG: 1 PA: 1 CL: 1 UZ: 1 TD: 1 TJ: 1 AM: 1 PR: 1 MM: 1"

    compare_and_rank_country_increases(before, after, top_x=10)

    # probe_ids = [ 28418, 1010444, 26383, 26896, 16924, 21534, 15647, 26145, 52770, 54053, 21543, 30508, 60976, 52792,
    #               20034, 28489, 53580, 62287, 64849, 60756, 29269, 1000793, 1005913, 50531, 15972, 1008227, 1008498, 1009779,
    #               53362, 53879, 51064, 61306, 17020, 19332, 1009803, 34956, 17038, 17039, 14737, 50321, 1004691, 17300, 17555,
    #               1000087,27289, 65708, 30896, 17083, 51137, 16834, 30402, 21957, 17099, 11724, 1010381, 11731, 28889,
    #               13018, 21209, 50649, 65020, 1003230, 54751, 54497, 12774, 16879, 61679, 25078, 17143, 3577, 26108]
    #
    # rank_countries_from_probe_ids(probe_ids, timestamp=1751218900)


    # filter_outages_if_repeated_threshold(input_file, output_file)
    # print(f"Filtered results written to {output_file}")
    # count_probes_from_country(
    #     os.path.join(_DATA_DIR, "all_raw.json"),
    #     "ES",
    #     1745840822,
    #     "asn_v4"
    # )
    # # fetch_and_save_all_probes_map(
    #     os.path.join(_DATA_DIR, "probe_asn_v4_map.json"),
    #     field= "asn_v4"
    # )

    # fetch_and_save_all_probes_raw(
    #     os.path.join(_DATA_DIR, "all_raw.json")
    # )
    # country_map = map_at_timestamp_from_all_raw(1745840822, "country_code")
    # with open(output_path, "w", encoding="utf-8") as f:
    #     json.dump(country_map, f, indent=2)
    # in_path = Path(os.path.join(_DATA_DIR, "all_raw.json"))
    # out_path = Path(os.path.join(_DATA_DIR, "asn_v4_country_total.json"))
    # create_probe_map(in_path, out_path)
    # save_mesh_measurements()
    # input_path = os.path.join(_LTA_DIR, "outages_report_filtered.txt")
    # output_path = os.path.join(_LTA_DIR, "outages_report_filtered_4mins.txt")
    #
    # def duration_seconds(duration_str):
    #     # Matches formats like 0:01:25, 1:43:10, 13:50:50, 0:00:38, etc.
    #     match = re.match(r'(?:(\d+) day[s]?, )?(\d+):(\d+):(\d+)', duration_str)
    #     if match:
    #         days = int(match.group(1) or 0)
    #         hours = int(match.group(2))
    #         minutes = int(match.group(3))
    #         seconds = int(match.group(4))
    #         return days * 86400 + hours * 3600 + minutes * 60 + seconds
    #     return 0
    #
    #
    # with open(input_path, 'r', encoding='utf-8') as infile, open(output_path, 'w', encoding='utf-8') as outfile:
    #     for line in infile:
    #         if 'Duration:' in line:
    #             dur_match = re.search(r'Duration:\s*([^)]+)', line)
    #             if dur_match:
    #                 dur_str = dur_match.group(1)
    #                 if duration_seconds(dur_str) >= 240:
    #                     outfile.write(line)
    #         else:
    #             outfile.write(line)
