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

import matplotlib as mpl

# -------------------------
# Constants (embedded as requested)
# -------------------------
_THIS_DIR = os.path.dirname(os.path.abspath(__file__))
_PROJECT_ROOT = os.path.normpath(os.path.join(_THIS_DIR, os.pardir, os.pardir))
_DATA_DIR = os.path.join(_PROJECT_ROOT, "detector", "data")

DATA_DIR = os.path.join(_DATA_DIR, "roots")
PROBE_COUNTRY_MAP_PATH = os.path.join(_DATA_DIR, "probe_country_map.json")
OUTPUT_DIR = os.path.join(_PROJECT_ROOT, "detector", "output", "DNSRoots", "Graphs", "Presentation")
PROBE_COUNTRY_ASN_MAP_PATH = os.path.join(_DATA_DIR, "asn_v4_country_total.json")

probe_info_map = load_probe_country_map(PROBE_COUNTRY_ASN_MAP_PATH)
# Update Matplotlib configuration for fonts and layout
mpl.rcParams.update({
    # "text.usetex": True,
    "pdf.fonttype": 42,  # Changed from 1 to 42
    "ps.fonttype": 42,   # Changed from 1 to 42
})

plt.rcParams['ps.useafm'] = True
plt.rcParams['pdf.use14corefonts'] = True
# plt.rcParams['text.usetex'] = True
plt.rcParams['pdf.fonttype'] = 42
plt.rcParams["figure.autolayout"] = True
plt.rcParams.update({'font.size': 14})

#https://www.sidnlabs.nl/downloads/4ZYbgAM6xtydn2DCkwMctt/8e9a3d7793e620ae2096bd24ba173399/BigTime_Characterizing_Large_Time_Service_Providers_tech_report_20251201.pdf


ROOT_SERVER_MEASUREMENTS = {
    # "A-root": 10309,
    # "B-root": 10310,
    # "C-root": 10311,
    # "D-root": 10312,
    # "E-root": 10313,
    # "F-root": 10304,
    # "G-root": 10314,
    # "H-root": 10315,
    # "I-root": 10305,
    # "J-root": 10316,
    "K-root": 10301,
    # "L-root": 10308,
    # "M-root": 10306,
}

MEASUREMENT_7000 = 7000   # for disconnect/connect events

START_TIMESTAMP = 1745820822 #1745395200 #1745820822
END_TIMESTAMP   = 1745930822 #1745415200 #1745930822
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

    # Track successful responses per country/root/bucket
    server_bins = {
        cc: {root: defaultdict(set) for root in ROOT_SERVER_MEASUREMENTS}
        for cc in countries
    }

    # Track different error types per country/root/bucket
    timeout_bins = {
        cc: {root: defaultdict(set) for root in ROOT_SERVER_MEASUREMENTS}
        for cc in countries
    }

    socketerror_bins = {
        cc: {root: defaultdict(set) for root in ROOT_SERVER_MEASUREMENTS}
        for cc in countries
    }

    senderror_bins = {
        cc: {root: defaultdict(set) for root in ROOT_SERVER_MEASUREMENTS}
        for cc in countries
    }

    missing_rdata_bins = {
        cc: {root: defaultdict(set) for root in ROOT_SERVER_MEASUREMENTS}
        for cc in countries
    }

    hijack_bins = {
        cc: {root: defaultdict(set) for root in ROOT_SERVER_MEASUREMENTS}
        for cc in countries
    }

    # Disconnections tracking
    disconnect_events_by_country = {cc: [] for cc in countries}

    start = START_TIMESTAMP
    while start < END_TIMESTAMP:
        end = min(start + BATCH_SECONDS, END_TIMESTAMP)
        print(f"Processing batch: {start} to {end}...")
        with ThreadPoolExecutor() as ex:
            futures = {}

            # Root servers
            for root, msm_id in ROOT_SERVER_MEASUREMENTS.items():
                futures[ex.submit(load_or_fetch, root, msm_id, start, end, False)] = ("root", root)

            # Measurement 7000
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

                        b = bin_timestamp(ts, BUCKET_SECONDS)
                        if b + BUCKET_SECONDS > END_TIMESTAMP:
                            continue
                        # Check for errors first
                        if "error" in ev:
                            err = ev["error"]
                            err_type = list(err.keys())[0] if err else None

                            if err_type == "timeout":
                                timeout_bins[cc][root_name][b].add(prb)
                            elif err_type == "socket":
                                socketerror_bins[cc][root_name][b].add(prb)
                            elif err_type == "senderror":
                                senderror_bins[cc][root_name][b].add(prb)
                            continue

                        # Check for DNS success (valid RDATA or hijack)
                        ans = ev.get("result", {}).get("answers", [])
                        rdata = ans[0]["RDATA"][0] if ans and ans[0].get("RDATA") else None

                        if rdata is None:
                            missing_rdata_bins[cc][root_name][b].add(prb)
                            continue
                        elif not is_valid_rdata(root_name, rdata):
                            hijack_bins[cc][root_name][b].add(prb)
                            continue

                        # Valid response → mark as online/successful
                        server_bins[cc][root_name][b].add(prb)

                else:
                    # Accumulate disconnections from measurement 7000
                    for cc in countries:
                        disconnect_events_by_country[cc].extend(results)

        start = end

    # Convert disconnect events into timelines
    disconnect_lines = {}
    for cc in countries:
        disconnect_lines[cc] = track_disconnections(
            disconnect_events_by_country[cc],
            country_probes[cc]
        )

    # Return all the bins
    return (
        server_bins,  # online/successful probes
        timeout_bins,  # timeout errors
        socketerror_bins,  # socket errors
        senderror_bins,  # send errors
        missing_rdata_bins,  # missing RDATA
        hijack_bins,  # hijacked responses
        country_probes,  # all probes per country
        disconnect_lines  # disconnect timeline
    )


# -------------------------
# Convert bins to counts for stacked bar chart
# -------------------------
def compute_stacked_data_per_country(
        server_bins,
        timeout_bins,
        socketerror_bins,
        senderror_bins,
        missing_rdata_bins,
        hijack_bins,
        country_probes
):
    """
    Convert all the bins into count data ready for stacked bar plotting.
    Returns a nested dict: {country: {root: [(ts, counts_dict), ...]}}
    where counts_dict = {"hijack": X, "senderror": Y, ...}
    """
    output = {}

    for cc in server_bins.keys():
        # Get all unique timestamps across all roots for this country
        all_ts = set()
        for root in server_bins[cc].keys():
            all_ts |= set(server_bins[cc][root].keys())
            all_ts |= set(timeout_bins[cc][root].keys())
            all_ts |= set(socketerror_bins[cc][root].keys())
            all_ts |= set(senderror_bins[cc][root].keys())
            all_ts |= set(missing_rdata_bins[cc][root].keys())
            all_ts |= set(hijack_bins[cc][root].keys())

        root_series = {}
        for root in server_bins[cc].keys():
            series = []
            for ts in sorted(all_ts):
                online = server_bins[cc][root].get(ts, set())
                timeout = timeout_bins[cc][root].get(ts, set())
                socketerr = socketerror_bins[cc][root].get(ts, set())
                senderr = senderror_bins[cc][root].get(ts, set())
                missing = missing_rdata_bins[cc][root].get(ts, set())
                hijack = hijack_bins[cc][root].get(ts, set())

                # Calculate non-responsive as: total - all categorized
                all_categorized = online | timeout | socketerr | senderr | missing | hijack
                nonresp = country_probes[cc] - all_categorized

                counts = {
                    "hijack": len(hijack),
                    "senderror": len(senderr),
                    "socketerror": len(socketerr),
                    "timeout": len(timeout),
                    "unresponsive": len(nonresp),
                    "missing_rdata": len(missing),
                }
                series.append((ts, counts))
            root_series[root] = series

        output[cc] = root_series

    return output


# -------------------------
# Plot one country + one root (stacked bars + disconnect line)
# -------------------------
def plot_country_root(cc, root, stacked_series, disconnect_series, total_probes):
    """
    Creates four presentation-ready plots:
    1. Empty graph with first marker only
    2. Disconnect series + two markers
    3. Disconnect + summed problematic bars + two markers
    4. Full stacked bars + disconnect + markers
    """
    VERTICAL_MARKERS_PT = [
        (1745836400, "Start", "#0050FF"),
        (1745836977, "7000", "#B00020"),
        # (1745836502, "10301", "#708090"),
    ]

    VERTICAL_MARKERS_ES = [
        (1745836400, "Start", "#0050FF"),
        (1745836991, "7000", "#B00020"),
        # (1745836991, "10301", "#ff6f61"),
    ]

    if cc == "Portugal":
        markers = VERTICAL_MARKERS_PT
    elif cc == "Spain":
        markers = VERTICAL_MARKERS_ES
    else:
        markers = VERTICAL_MARKERS_PT

    # Plot 1: Empty with first marker only
    plot_empty_with_marker(cc, root, total_probes, markers[:1])

    # Plot 2: Disconnect series + two markers
    plot_disconnect_only(cc, root, disconnect_series, total_probes, markers[:2])

    # Plot 3: Disconnect + summed problematic + two markers
    plot_disconnect_and_summed(cc, root, stacked_series, disconnect_series, total_probes, markers[:2])

    # Plot 4: Full stacked + disconnect + markers
    plot_full_stacked(cc, root, stacked_series, disconnect_series, total_probes, markers)


def plot_empty_with_marker(cc, root, total_probes, markers):
    """Plot 1: Empty plot with only the first vertical marker"""
    fig, ax = plt.subplots(figsize=(16, 7))
    ax.set_title(f"{root} — {cc}", fontsize=16, weight='bold')

    # Set appropriate time range based on START/END_TIMESTAMP
    start_date = datetime.utcfromtimestamp(START_TIMESTAMP)
    end_date = datetime.utcfromtimestamp(END_TIMESTAMP)
    ax.set_xlim(start_date, end_date)

    _plot_vertical_markers(ax, markers, total_probes)

    ax.set_ylim(0, total_probes)
    ax.set_xlabel("UTC Time", fontsize=14, color="#505050")
    ax.set_ylabel("Probe Count", fontsize=14, color="#505050")
    ax.grid(axis='y', alpha=0.3, linestyle="--", color="#A0A0A0")

    ensure_dir(OUTPUT_DIR)
    out = os.path.join(OUTPUT_DIR, f"1_empty_marker_{cc}_{root}.png")
    fig.savefig(out, dpi=150, bbox_inches='tight')
    print(f"✓ Saved {out}")
    plt.close()


def plot_disconnect_only(cc, root, disconnect_series, total_probes, markers):
    """Plot 2: Disconnect series + two markers"""
    fig, ax = plt.subplots(figsize=(16, 7))
    ax.set_title(f"{root} — {cc} (Disconnections)", fontsize=16, weight='bold')

    if disconnect_series:
        xd = [datetime.utcfromtimestamp(ts) for ts, _ in disconnect_series]
        yd = [count for _, count in disconnect_series]
        ax.plot(xd, yd, label="Disconnected (7000)", linewidth=2.5, color="#B00020",
                marker="o", markersize=5, markerfacecolor="#B00020",
                markeredgewidth=0.0, alpha=0.95, zorder=10)

    _plot_vertical_markers(ax, markers, total_probes)

    ax.set_ylim(0, total_probes)
    ax.set_xlabel("UTC Time", fontsize=14, color="#505050")
    ax.set_ylabel("Probe Count", fontsize=14, color="#505050")
    ax.grid(axis='y', alpha=0.3, linestyle="--", color="#A0A0A0")
    ax.legend(fontsize=15, loc="upper right", frameon=True, fancybox=True, shadow=True)

    ensure_dir(OUTPUT_DIR)
    out = os.path.join(OUTPUT_DIR, f"2_disconnect_{cc}_{root}.png")
    fig.savefig(out, dpi=150, bbox_inches='tight')
    print(f"✓ Saved {out}")
    plt.close()


def plot_disconnect_and_summed(cc, root, stacked_series, disconnect_series, total_probes, markers):
    """Plot 3: Disconnect series + summed problematic bars + two markers"""
    fig, ax = plt.subplots(figsize=(16, 7))
    ax.set_title(f"{root} — {cc} (Problematic + Disconnections)", fontsize=16, weight='bold')

    # Sum all error types into total problematic count
    timestamps = [ts for ts, _ in stacked_series]
    x_dates = [datetime.utcfromtimestamp(ts) for ts in timestamps]
    problematic_counts = [sum(counts.values()) for _, counts in stacked_series]

    bar_width = (x_dates[1] - x_dates[0]) if len(x_dates) > 1 else 1

    ax.bar(x_dates, problematic_counts, width=bar_width,
           label="Problematic (Root)", color="#00A4A7",
           linewidth=0.5, align='edge', alpha=1)

    # Add disconnect series
    if disconnect_series:
        xd = [datetime.utcfromtimestamp(ts) for ts, _ in disconnect_series]
        yd = [count for _, count in disconnect_series]
        ax.plot(xd, yd, label="Disconnected (7000)", linewidth=2.5, color="#B00020",
                marker="o", markersize=5, markerfacecolor="#B00020",
                markeredgewidth=0.0, alpha=0.95, zorder=10)

    _plot_vertical_markers(ax, markers, total_probes)

    ax.set_ylim(0, total_probes)
    ax.set_xlabel("UTC Time", fontsize=14, color="#505050")
    ax.set_ylabel("Probe Count", fontsize=14, color="#505050")
    ax.grid(axis='y', alpha=0.3, linestyle="--", color="#A0A0A0")
    ax.legend(fontsize=15, loc="upper right", frameon=True, fancybox=True, shadow=True)

    ensure_dir(OUTPUT_DIR)
    out = os.path.join(OUTPUT_DIR, f"3_disconnect_summed_{cc}_{root}.png")
    fig.savefig(out, dpi=150, bbox_inches='tight')
    print(f"✓ Saved {out}")
    plt.close()


def plot_full_stacked(cc, root, stacked_series, disconnect_series, total_probes, markers):
    """Plot 4: Full stacked bars + disconnections + all markers"""
    fig, ax = plt.subplots(figsize=(16, 7))
    ax.set_title(f"{root} — {cc} (Stacked Error Types + Disconnections)", fontsize=16, weight='bold')

    colors = {
        "hijack": "#457B9D",
        "senderror": "#F4A261",
        "socketerror": "#2A9D8F",
        "timeout": "#FF6F61",
        "unresponsive": "#585858",
        "missing_rdata": "#E9C46A",
    }
    stack_order = ["missing_rdata", "senderror", "unresponsive", "timeout", "socketerror", "hijack"]

    timestamps = [ts for ts, _ in stacked_series]
    x_dates = [datetime.utcfromtimestamp(ts) for ts in timestamps]
    data_arrays = {cat: [counts.get(cat, 0) for _, counts in stacked_series] for cat in stack_order}
    bar_width = (x_dates[1] - x_dates[0]) if len(x_dates) > 1 else 1

    bottom = [0] * len(timestamps)
    for category in stack_order:
        ax.bar(x_dates, data_arrays[category], bottom=bottom, width=bar_width,
               label=category.replace("_", " ").title(), color=colors[category],
               linewidth=0.5, align='edge')
        bottom = [b + data_arrays[category][i] for i, b in enumerate(bottom)]

    if disconnect_series:
        xd = [datetime.utcfromtimestamp(ts) for ts, _ in disconnect_series]
        yd = [count for _, count in disconnect_series]
        ax.plot(xd, yd, label="Disconnected (7000)", linewidth=2.5, color="#B00020",
                marker="o", markersize=5, markerfacecolor="#B00020",
                markeredgewidth=0.0, alpha=0.95, zorder=10)

    _plot_vertical_markers(ax, markers, total_probes)

    ax.set_ylim(0, total_probes)
    ax.set_xlabel("UTC Time", fontsize=14, color="#505050")
    ax.set_ylabel("Probe Count", fontsize=14, color="#505050")
    ax.grid(axis='y', alpha=0.3, linestyle="--", color="#A0A0A0")
    ax.legend(fontsize=15, loc="upper right", frameon=True, fancybox=True, shadow=True)

    ensure_dir(OUTPUT_DIR)
    out = os.path.join(OUTPUT_DIR, f"4_full_stacked_{cc}_{root}.png")
    fig.savefig(out, dpi=150, bbox_inches='tight')
    print(f"✓ Saved {out}")
    plt.close()


def _plot_vertical_markers(ax, markers, total_probes):
    """Helper to plot vertical marker lines with labels"""
    for i, (ts, label, color) in enumerate(markers):
        marker_time = datetime.utcfromtimestamp(ts)
        ax.axvline(marker_time, color=color, linestyle='--', linewidth=3, alpha=0.8, zorder=5)

        time_str = marker_time.strftime('%H:%M:%S')

        ha = 'right' if i == 0 else 'left'
        offset = 10
        x_offset = -offset if i == 0 else offset  # pixels
        y_offset = 0.98 if i % 3  != 2 else 0.5
        ax.annotate(
            f"{label}\n{time_str}",
            xy=(marker_time, total_probes * y_offset),
            xytext=(x_offset, 0),
            textcoords='offset points',
            rotation=0,
            verticalalignment='top',
            horizontalalignment=ha,
            fontsize=14,
            fontweight='bold',
            color=color,
            bbox=dict(boxstyle='round,pad=0.5', facecolor='white', edgecolor=color, linewidth=2, alpha=0.9),
            zorder=11
        )


# -------------------------
# Main refactored run function
# -------------------------
def run_for_countries(countries):
    # Compute all bins
    (
        server_bins,
        timeout_bins,
        socketerror_bins,
        senderror_bins,
        missing_rdata_bins,
        hijack_bins,
        country_probes,
        disconnect_lines
    ) = compute_bins_and_disconnects(countries)

    # Convert to stacked data
    stacked_data = compute_stacked_data_per_country(
        server_bins,
        timeout_bins,
        socketerror_bins,
        senderror_bins,
        missing_rdata_bins,
        hijack_bins,
        country_probes
    )

    # Plot each country × root combination
    for cc in countries:
        for root in ROOT_SERVER_MEASUREMENTS.keys():
            country_label = "Portugal" if cc == "PT" else "Spain" if cc == "ES" else cc
            plot_country_root(
                country_label,
                root,
                stacked_data[cc][root],
                disconnect_lines[cc],
                len(country_probes[cc])
            )

    print(f"\n🎉 Generated {len(countries) * len(ROOT_SERVER_MEASUREMENTS)} plots!")


# -------------------------
# Example run
# -------------------------
if __name__ == "__main__":
    run_for_countries(["PT", "ES"])#["PT", "ES", "BR", "BY", "US", "IR"]