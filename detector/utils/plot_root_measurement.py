"""
multi_country_root_plot.py + 7000 disconnection integration
"""

import os
import gzip
import json
import re
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
import matplotlib.pyplot as plt
from detector.utils.utils import (
    load_results_from_gzip,
    save_results_as_gzip,
    load_probe_country_map
)
# -------------------------
# Constants (embedded as requested)
# -------------------------
DATA_DIR = r"D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\roots"
PROBE_COUNTRY_MAP_PATH = r"D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\probe_country_map.json"
OUTPUT_DIR = r"D:\Uni\Master-Thesis\atlas-outage-detection\detector\output\DNSRoots\Graphs\Nonresp_chart_7000"
PROBE_COUNTRY_ASN_MAP_PATH = r"D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\asn_v4_country_total.json"

probe_info_map = load_probe_country_map(PROBE_COUNTRY_ASN_MAP_PATH)
# Update Matplotlib configuration for fonts and layout
plt.rcParams['ps.useafm'] = True
plt.rcParams['pdf.use14corefonts'] = True
# plt.rcParams['text.usetex'] = True
plt.rcParams['pdf.fonttype'] = 42
plt.rcParams["figure.autolayout"] = True
plt.rcParams.update({'font.size': 14})

ROOT_SERVER_MEASUREMENTS = {
    # "A-root (IPv4)": 10309,
    # "B-root (IPv4)": 10310,
    # "B-root (IPv6)": 11310,
    # "C-root": 10311,
    # "D-root": 10312,
    # "E-root": 10313,
    # "F-root": 10304,
    # "G-root": 10314,
    # "H-root": 10315,
    # "I-root": 10305,
    # "J-root": 10316,
    "K-root": 10301,
    "K-rootV6": 11301,
    # "L-root": 10308,
    # "M-root": 10306,
}

MEASUREMENT_7000 = 7000   # for disconnect/connect events

START_TIMESTAMP = 1745720022
END_TIMESTAMP   = 1745730022
BATCH_SECONDS   = 10000
BUCKET_SECONDS  = 240

ROOT_RDATA_REGEX = {
    "A-root": r"^nnn1-[a-z0-9]+(?:-[0-9]+)?$",      # e.g. nnn1-defra-4, nnn1-lon8, nnn1-ams5
    "B-root": r"^b[0-9]+-[a-z0-9]+$",               # e.g. b1-scl, b2-ams, b3-lax
    "K-root": r"^ns[1-9]\.[a-z]{2}-[a-z0-9]+\.[kK]\.ripe\.net$",
    # e.g. ns1.nl-ams.k.ripe.net, ns2.us-mia.k.ripe.net, ns3.ro-buh.k.ripe.net
}
# -------------------------
# Detector helper functions
# -------------------------
from detector.utils.utils import fetch_measurement_results, map_at_timestamp_from_all_raw, enrich_with_probe_info

def is_valid_rdata(root_name, rdata):
    pattern = ROOT_RDATA_REGEX.get(root_name)
    if not pattern:
        return True  # if no regex defined → assume valid
    return bool(re.match(pattern, rdata))

def load_probe_country_map(path):
    with open(path, "rt", encoding="utf-8") as f:
        return json.load(f)


def load_results_from_gzip(path):
    with gzip.open(path, "rt", encoding="utf-8") as f:
        return json.load(f)


def save_results_as_gzip(results, path):
    with gzip.open(path, "wt", encoding="utf-8") as f:
        json.dump(results, f)


def classify_result(rec):
    if "result" in rec and isinstance(rec["result"], dict):
        return True
    return False


def bin_timestamp(ts, size):
    bucket_index = (ts - START_TIMESTAMP) // BUCKET_SECONDS
    return START_TIMESTAMP + bucket_index * BUCKET_SECONDS


def ensure_dir(p):
    os.makedirs(p, exist_ok=True)


# -------------------------
# Load-or-fetch for roots & for 7000
# -------------------------
def load_or_fetch(root_name, msm_id, start, end, is_7000=False):
    if is_7000:
        filename = f"7000_{start}_{end}.json.gz"
    else:
        filename = f"{root_name}_dns_{start}_{end}.json.gz"
    path = os.path.join(DATA_DIR, filename)

    if os.path.exists(path):
        try:
            return load_results_from_gzip(path)
        except:
            pass

    results = fetch_measurement_results(msm_id, start, end)
    save_results_as_gzip(results, path)
    return results


# -------------------------
# Track disconnections for a country (your exact logic)
# -------------------------
def track_disconnections(events, country_probes):
    offline = set()
    timeline = []

    for ev in sorted(events, key=lambda e: e["timestamp"]):
        ts = ev["timestamp"]
        prb_id = ev.get("prb_id")
        if prb_id not in country_probes:
            continue

        if ev.get("event") == "disconnect":
            offline.add(prb_id)
        elif ev.get("event") == "connect":
            offline.discard(prb_id)

        if not timeline or timeline[-1][1] != len(offline):
            timeline.append((ts, len(offline)))

    return timeline


# -------------------------
# MAIN PIPELINE
# -------------------------
def compute_bins_and_disconnects(countries):
    probe_country = map_at_timestamp_from_all_raw(1745900822, "country_code")

    country_probes = {
        cc: {int(pid) for pid, c in probe_country.items() if c == cc}
        for cc in countries
    }

    # responsiveness
    server_bins = {
        cc: {root: defaultdict(set) for root in ROOT_SERVER_MEASUREMENTS}
        for cc in countries
    }

    hijack_bins = {
        cc: {root: defaultdict(list) for root in ROOT_SERVER_MEASUREMENTS}
        for cc in countries
    }

    # disconnections
    disconnect_events_by_country = {cc: [] for cc in countries}

    start = START_TIMESTAMP
    while start < END_TIMESTAMP:
        end = min(start + BATCH_SECONDS, END_TIMESTAMP)

        with ThreadPoolExecutor() as ex:
            futures = {}

            # root servers
            for root, msm_id in ROOT_SERVER_MEASUREMENTS.items():
                futures[ex.submit(load_or_fetch, root, msm_id, start, end, False)] = ("root", root)

            # measurement 7000
            futures[ex.submit(load_or_fetch, "7000", MEASUREMENT_7000, start, end, True)] = ("7000", None)

            for fut in as_completed(futures):
                type_tag, root_name = futures[fut]
                results = fut.result()
                if not results:
                    continue

                results = sorted(results, key=lambda e: e["timestamp"])
                enrich_with_probe_info(results, probe_info_map)
                if type_tag == "root":
                    for ev in results:
                        ts = ev.get("timestamp")
                        prb = ev.get("prb_id")
                        cc = ev.get("country")

                        if cc not in countries:
                            continue

                        # Valid response → mark responsive
                        b = bin_timestamp(ts, BUCKET_SECONDS)
                        server_bins[cc][root_name][b].add(prb)

                else:
                    # accumulate disconnections
                    for cc in countries:
                        # store all events; sorted later
                        disconnect_events_by_country[cc].extend(results)

        start = end

    # convert disconnect events into timelines
    disconnect_lines = {}
    for cc in countries:
        disconnect_lines[cc] = track_disconnections(disconnect_events_by_country[cc], country_probes[cc])

    return server_bins, country_probes, disconnect_lines, hijack_bins


# -------------------------
# Convert response bins → nonresponsive counts
# -------------------------
def compute_nonresponsive_per_country(server_bins, country_probes):
    output = {}

    for cc, roots_map in server_bins.items():
        all_ts = set()
        for r in roots_map:
            all_ts |= set(roots_map[r].keys())

        root_series = {}
        for r, bins in roots_map.items():
            s = []
            for ts in sorted(all_ts):
                responsive = bins.get(ts, set())
                nonresp = len(country_probes[cc] - responsive)
                s.append((ts, nonresp))
                # if(cc == "UZ"):
                #     print(f"UZ - {r} - {ts}: offline:{nonresp}, total={len(country_probes[cc])}, responsive={responsive}")
            root_series[r] = s

        output[cc] = root_series

    return output


# -------------------------
# Plotting (roots + 7000 disconnects)
# -------------------------
def plot_country(cc, root_series, disconnect_series, hijack_series, country_probes):
    fig, ax = plt.subplots(figsize=(16, 8))
    ax.set_title(f"Problematic Probes and Disconnections — {cc}", fontsize=30, weight='bold')

    # Distinct line styles and markers for black and white printing
    line_styles = [
        {'linestyle': '-', 'marker': '^', 'color': '#1f77b4'},      # solid, circle, blue
        {'linestyle': '--', 'marker': 's', 'color': '#ff7f0e'},     # dashed, square, orange
        {'linestyle': '-.', 'marker': 'o', 'color': '#2ca02c'},     # dash-dot, triangle up, green
        {'linestyle': ':', 'marker': 'D', 'color': '#9F2B68'},      # dotted, diamond, purple
        {'linestyle': '-', 'marker': 'v', 'color': '#9467bd'},      # solid, triangle down, purple
        {'linestyle': '--', 'marker': 'p', 'color': '#8c564b'},     # dashed, pentagon, brown
        {'linestyle': '-.', 'marker': '*', 'color': '#e377c2'},     # dash-dot, star, pink
        {'linestyle': ':', 'marker': 'X', 'color': '#7f7f7f'},      # dotted, X, gray
    ]

    ax.set_ylim(0, len(country_probes[cc]))

    # Plot nonresponsive with distinct styles and colors
    for i, (root, s) in enumerate(root_series.items()):
        x = [datetime.utcfromtimestamp(ts) for ts, _ in s[1:-1]]
        y = [v for _, v in s[1:-1]]

        root_name_map = {
            "K-root": "K-root (IPv4)",
            "K-rootV6": "K-root (IPv6)",
        }

        display_name = root_name_map.get(root, root)
        style = line_styles[i % len(line_styles)]

        ax.plot(
            x, y,
            label=f"{display_name}",
            linewidth=4.0,  # Increased from 2.5 to 4.0
            color=style['color'],
            linestyle=style['linestyle'],
            marker=style['marker'],
            markersize=14,  # Increased from 8 to 10
            markerfacecolor='white',
            markeredgecolor=style['color'],
            markeredgewidth=2.5,  # Increased from 1.5 to 2.5
            alpha=0.9
        )

    # Plot disconnects (7000) with thicker solid line in red
    if disconnect_series:
        xd = [datetime.utcfromtimestamp(ts) for ts, _ in disconnect_series]
        yd = [v for _, v in disconnect_series]

        ax.plot(
            xd, yd,
            label="Disconnected",
            linewidth=5.0,  # Increased from 3.5 to 5.0
            color='#B00020',
            linestyle='-',
            marker='x',
            markersize=12,  # Increased from 10 to 12
            markeredgewidth=3.5,  # Increased from 2.5 to 3.5
            alpha=1.0
        )

    ax.set_xlabel("UTC Time", fontsize=20, weight='bold')
    ax.set_ylabel("Problematic Probe Count", fontsize=24, weight='bold')
    ax.grid(alpha=0.4, linestyle="--", color="#505050", linewidth=0.8)
    ax.legend(fontsize=33, loc="upper left", frameon=True, fancybox=False, shadow=False, edgecolor='black')

    # Increase tick label sizes
    ax.tick_params(axis='both', which='major', labelsize=28)

    ensure_dir(OUTPUT_DIR)
    out = os.path.join(OUTPUT_DIR, f"nonresp_7000_{cc}.png")
    fig.savefig(out, dpi=200, bbox_inches='tight')
    print(f"✓ Saved {out}")

    plt.close()

def compute_hijacks_per_country(hijack_bins):
    output = {}

    for cc, roots_map in hijack_bins.items():
        root_series = {}
        for root, bins in roots_map.items():
            s = []
            for ts in sorted(bins.keys()):
                hijackers = bins[ts]          # list of RDATA strings
                count = len(hijackers)
                s.append((ts, count, hijackers))
            root_series[root] = s
        output[cc] = root_series

    return output

# -------------------------
# Entry point
# -------------------------
def run_for_countries(countries):
    server_bins, country_probes, disconnect_lines, hijack_bins = compute_bins_and_disconnects(countries)
    nonresp = compute_nonresponsive_per_country(server_bins, country_probes)
    hijacks = compute_hijacks_per_country(hijack_bins)

    for cc in countries:
        plot_country(cc, nonresp[cc], disconnect_lines[cc], hijacks[cc], country_probes)


# -------------------------
# Example run
# -------------------------
if __name__ == "__main__":
    run_for_countries(["PT", "ES", "BR", "US"])