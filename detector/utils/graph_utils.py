import re
from typing import List, Dict, Optional

import numpy as np
import seaborn as sns
import matplotlib.pyplot as plt
import pandas as pd
from matplotlib.widgets import Slider
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor
from detector.utils.utils import (
    fetch_measurement_results,
    load_probe_country_map, map_at_timestamp_from_all_raw
)

MEASUREMENT_7000 = 7000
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
BIN_SIZE = 240  # 4 minutes in seconds
PROBE_COUNTRY_MAP_PATH = r"D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\probe_country_map.json"

INPUT_PATH = r"D:\Uni\Master-Thesis\atlas-outage-detection\detector\output\ConnectDisconnect\LongTermAnalysis\outages_report_filtered_4mins.txt"
INPUT_VALIDATED_PATH = r'D:\Uni\Master-Thesis\atlas-outage-detection\detector\output\ConnectDisconnect\LongTermAnalysis\outages_report_filtered_4mins_validated.txt'
OUTPUT_DIR = r"D:\Uni\Master-Thesis\atlas-outage-detection\detector\output\DNSRoots\Graphs"

plt.rcParams['ps.useafm'] = True
plt.rcParams['pdf.use14corefonts'] = True
plt.rcParams['pdf.fonttype'] = 42
plt.rcParams["figure.autolayout"] = True
plt.rcParams.update({'font.size': 14})


def parse_duration_to_seconds(duration_str):
    # Handles "2 days, 1:58:14" and "0:03:48"
    day_match = re.match(r"(\d+)\s+days?,\s*(\d+):(\d+):(\d+)", duration_str)
    time_match = re.match(r"(\d+):(\d+):(\d+)", duration_str)

    if day_match:
        days, h, m, s = map(int, day_match.groups())
        return timedelta(days=days, hours=h, minutes=m, seconds=s).total_seconds()
    elif time_match:
        h, m, s = map(int, time_match.groups())
        return timedelta(hours=h, minutes=m, seconds=s).total_seconds()
    return None

def parse_duration_to_minutes(duration_str):
    """Convert duration string like '0:03:06' to total minutes."""
    h, m, s = map(int, duration_str.split(':'))
    return h * 60 + m + s / 60

def plot_false_positives_by_country(file_path):
    # Initialize counters
    country_fp_counts = defaultdict(lambda: {'short': 0, 'long': 0})

    # Read and parse the file
    with open(file_path, 'r', encoding='utf-8') as f:
        for line in f:
            if 'FALSE POSITIVE' in line:
                # Extract country and duration
                country_match = re.search(r'Country (\w+)', line)
                duration_match = re.search(r'Duration: (\d+:\d+:\d+)', line)

                if country_match and duration_match:
                    country = country_match.group(1)
                    duration_minutes = parse_duration_to_minutes(duration_match.group(1))

                    if duration_minutes < 4:
                        country_fp_counts[country]['short'] += 1
                    else:
                        country_fp_counts[country]['long'] += 1

    # Prepare data for plotting
    countries = sorted(country_fp_counts.keys())
    short_counts = [country_fp_counts[c]['short'] for c in countries]
    long_counts = [country_fp_counts[c]['long'] for c in countries]

    # Plot
    fig, ax = plt.subplots()
    ax.bar(countries, short_counts, label='Short (<4 min)', color='skyblue')
    ax.bar(countries, long_counts, bottom=short_counts, label='Long (≥4 min)', color='steelblue')

    ax.set_ylabel('False Positive Count')
    ax.set_title('False Positives by Country and Duration')
    ax.legend()
    plt.xticks(rotation=45)
    plt.tight_layout()
    plt.show()


def plot_outages_by_duration(file_path):
    stats = defaultdict(lambda: {
        'short_confirmed': 0, 'short_fp': 0,
        'long_confirmed': 0, 'long_fp': 0
    })

    with open(file_path, 'r', encoding='utf-8') as f:
        for line in f:
            country_match = re.search(r'Country (\w+)', line)
            duration_match = re.search(r'Duration: (\d+:\d+:\d+)', line)

            if country_match and duration_match:
                country = country_match.group(1)
                duration = parse_duration_to_minutes(duration_match.group(1))
                is_fp = 'FALSE POSITIVE' in line
                is_confirmed = 'CONFIRMED' in line

                if duration < 4:
                    if is_fp:
                        stats[country]['short_fp'] += 1
                    elif is_confirmed:
                        stats[country]['short_confirmed'] += 1
                else:
                    if is_fp:
                        stats[country]['long_fp'] += 1
                    elif is_confirmed:
                        stats[country]['long_confirmed'] += 1

    countries = sorted(stats.keys())
    x = range(len(countries))
    bar_width = 0.5  # Thicker bars

    short_confirmed = [stats[c]['short_confirmed'] for c in countries]
    short_fp = [stats[c]['short_fp'] for c in countries]
    long_confirmed = [stats[c]['long_confirmed'] for c in countries]
    long_fp = [stats[c]['long_fp'] for c in countries]

    fig, ax = plt.subplots(figsize=(12, 6))

    # Short outages
    short_bars_confirmed = ax.bar([i - bar_width/2 for i in x], short_confirmed, width=bar_width, label='Short Confirmed', color='steelblue')
    short_bars_fp = ax.bar([i - bar_width/2 for i in x], short_fp, width=bar_width, bottom=short_confirmed, label='Short False Positive', color='lightblue')

    # Long outages
    long_bars_confirmed = ax.bar([i + bar_width/2 for i in x], long_confirmed, width=bar_width, label='Long Confirmed', color='darkorange')
    long_bars_fp = ax.bar([i + bar_width/2 for i in x], long_fp, width=bar_width, bottom=long_confirmed, label='Long False Positive', color='moccasin')

    # Add value labels
    def add_labels(bars, bottoms):
        for bar, bottom in zip(bars, bottoms):
            height = bar.get_height()
            if height > 0:
                ax.text(bar.get_x() + bar.get_width()/2, bottom + height/2,
                        f'{int(height)}', ha='center', va='center', fontsize=9, color='black')

    add_labels(short_bars_confirmed, [0]*len(x))
    add_labels(short_bars_fp, short_confirmed)
    add_labels(long_bars_confirmed, [0]*len(x))
    add_labels(long_bars_fp, long_confirmed)

    ax.set_xticks(x)
    ax.set_xticklabels(countries)
    ax.set_ylabel('Outage Count')
    ax.set_title('Outages by Country and Duration (Confirmed vs False Positive)')
    ax.legend()
    plt.tight_layout()
    plt.show()

def extract_durations(path):
    durations = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            match = re.search(r"Duration: ([\d\s\w,:]+)", line)
            if match:
                seconds = parse_duration_to_seconds(match.group(1))
                if seconds:
                    durations.append(seconds)
    return durations

def plot_duration_bins(durations):
    # Define bins in seconds
    bins = [60, 600, 3600, 21600, 86400, 172800]  # 1min, 10min, 1hr, 6hr, 1d, 2d
    labels = ["<1min", "1–10min", "10–60min", "1–6hr", "6–24hr", "1–2d", ">2d"]
    counts = [0] * len(labels)

    for d in durations:
        for i, b in enumerate(bins):
            if d <= b:
                counts[i] += 1
                break
        else:
            counts[-1] += 1  # >2d

    plt.figure(figsize=(10, 6))
    plt.bar(labels, counts, color="darkcyan")
    plt.ylabel("Number of Outages")
    plt.xlabel("Outage Duration")
    plt.title("Outage Duration Distribution")
    plt.grid(axis="y", linestyle="--", alpha=0.5)
    plt.tight_layout()
    plt.show()


def plot_pdf(durations):
    plt.figure(figsize=(10, 6))
    sns.histplot(durations, bins=100, stat="density", kde=True, color="steelblue")
    plt.xlabel("Outage Duration")
    plt.ylabel("Probability Density")
    plt.title("PDF of Outage Durations")
    plt.grid(True, which="both", linestyle="--", linewidth=0.5)
    plt.tight_layout()
    plt.show()

def bin_timestamp(ts, bin_size):
    return ts - (ts % bin_size) + bin_size

def fetch_all_measurements(start_ts, end_ts):
    with ThreadPoolExecutor() as executor:
        futures = {
            "7000": executor.submit(fetch_measurement_results, MEASUREMENT_7000, start_ts, end_ts)
        }
        for name, msm_id in ROOT_SERVER_MEASUREMENTS.items():
            futures[name] = executor.submit(fetch_measurement_results, msm_id, start_ts, end_ts)

        results = {name: future.result() for name, future in futures.items()}
        return results["7000"], {name: results[name] for name in ROOT_SERVER_MEASUREMENTS}

def track_disconnections(events, country_probes):
    offline = set()
    timeline = []
    connect_spikes = defaultdict(int)

    for ev in sorted(events, key=lambda e: e["timestamp"]):
        ts = ev["timestamp"]
        prb_id = ev.get("prb_id")
        if prb_id not in country_probes:
            continue

        if ev["event"] == "disconnect":
            offline.add(prb_id)
        elif ev["event"] == "connect":
            offline.discard(prb_id)
            connect_spikes[ts] += 1

        if not timeline or timeline[-1][1] != len(offline):
            timeline.append((ts, len(offline)))

    connect_series = sorted(connect_spikes.items())
    return timeline, connect_series

def bin_root_responses_per_server(root_results, country_probes):
    server_bins = defaultdict(lambda: defaultdict(set))

    for server_name, results in root_results.items():
        for r in results:
            prb_id = r.get("prb_id")
            if prb_id not in country_probes:
                continue
            if isinstance(r.get("result"), dict):
                ts_bin = bin_timestamp(r["timestamp"], BIN_SIZE)
                server_bins[server_name][ts_bin].add(prb_id)

    return server_bins

def compute_non_responsive_bins(server_bins, country_probes):
    all_bins = set()
    for bins in server_bins.values():
        all_bins.update(bins.keys())

    non_responsive = {}
    for ts in sorted(all_bins):
        responsive = set()
        for server in server_bins:
            responsive.update(server_bins[server].get(ts, set()))
        non_responsive[ts] = len(country_probes - responsive)

    return sorted(non_responsive.items())

def compute_non_responsive_per_server_bins(server_bins, country_probes):
    """
    For each server, compute how many probes in country_probes
    did NOT respond at each timestamp.
    Returns: dict[server_name] -> list of (ts, non_responsive_count)
    """
    per_server_nonresp = {}
    for server, bins in server_bins.items():
        series = []
        for ts in sorted(bins.keys()):
            responsive = bins[ts]
            nonresp_count = len(country_probes - responsive)
            series.append((ts, nonresp_count))
        per_server_nonresp[server] = series
    return per_server_nonresp


def plot_all_series(disconnect_series, connect_series, server_bins,
                    non_responsive_series, per_server_nonresp, country_code,
                    threshold: Optional[int] = None, max_vlines: int = 1, threshold_root: Optional[int] = None):
    from matplotlib.dates import DateFormatter

    VERTICAL_MARKERS = [
        (1745836400, "Start", "#0050FF"),
        (1745836977, "7000", "#B00020"),
        (1745836560, "10301", "#708090")
    ]

    plt.figure(figsize=(16, 8))

    line_styles = [
        {'linestyle': '-', 'marker': 'o', 'color': '#FF6F61'},
        {'linestyle': '--', 'marker': 's', 'color': '#ff7f0e'},
        {'linestyle': '-.', 'marker': '^', 'color': '#2ca02c'},
        {'linestyle': ':', 'marker': 'D', 'color': '#d62728'},
        {'linestyle': '-', 'marker': 'v', 'color': '#9467bd'},
        {'linestyle': '--', 'marker': 'p', 'color': '#8c564b'},
        {'linestyle': '-.', 'marker': '*', 'color': '#e377c2'},
        {'linestyle': ':', 'marker': 'X', 'color': '#7f7f7f'},
    ]

    if len(disconnect_series) > 2:
        disconnect_series = disconnect_series[1:-1]

    ax = plt.gca()

    if disconnect_series:
        x1 = [datetime.utcfromtimestamp(ts) for ts, _ in disconnect_series]
        y1 = [count for _, count in disconnect_series]
        ax.plot(x1, y1, linestyle='-', color='#585858',
                linewidth=4.0, marker='x', markersize=10,
                markeredgewidth=2.5, label="Disconnected Probes")

    server_vline_counts = defaultdict(int)
    for idx, (server_name, series) in enumerate(per_server_nonresp.items()):
        original_series = series
        if len(series) > 2:
            series = series[1:-1]

        if not series:
            continue

        x = [datetime.utcfromtimestamp(ts) for ts, _ in series]
        y = [count for _, count in series]

        style = line_styles[idx % len(line_styles)]

        ax.plot(x, y, linestyle=style['linestyle'], linewidth=4.0,
                color=style['color'], marker=style['marker'],
                markersize=10, markerfacecolor='white',
                markeredgecolor=style['color'], markeredgewidth=2.5,
                label=f"{server_name} Problematic Probes")

    # Plot vertical markers with alternating alignment
    for i, (ts, label, color) in enumerate(VERTICAL_MARKERS):
        marker_time = datetime.utcfromtimestamp(ts)
        ax.axvline(marker_time, color=color, linestyle='--', linewidth=3, alpha=0.8, zorder=5)

        time_str = marker_time.strftime('%H:%M:%S')

        ha = 'right' if i % 3 == 0 else 'left'
        offset = 15
        x_offset = -offset if i % 3 == 0 else offset

        ax.annotate(
            f"{label}\n{time_str}",
            xy=(marker_time, ax.get_ylim()[1] * 0.98),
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

    ax.set_title(f"Probe Connectivity vs Root Server Responses — {country_code}",
                 fontsize=20, weight='bold')
    ax.set_xlabel("Time (UTC)", fontsize=18, weight='bold')
    ax.set_ylabel("Number of Probes", fontsize=18, weight='bold')
    ax.legend(fontsize=16, loc='best', frameon=True, fancybox=False,
              shadow=False, edgecolor='black')
    ax.grid(True, linestyle="--", alpha=0.4, color="#505050", linewidth=0.8)
    ax.tick_params(axis='both', which='major', labelsize=16)

    date_formatter = DateFormatter('%d-%m-%y %H:%M')
    ax.xaxis.set_major_formatter(date_formatter)
    plt.setp(ax.xaxis.get_majorticklabels(), rotation=0, ha='right')

    plt.tight_layout()
    plt.show()

def run_analysis(start_ts, end_ts, country_code):
    print(f"Analyzing {country_code} from {start_ts} to {end_ts}")
    country_map = map_at_timestamp_from_all_raw(1755313200, "country_code")
    country_probes = {int(pid) for pid, cc in country_map.items() if cc == country_code}

    events_7000, root_results = fetch_all_measurements(start_ts, end_ts)
    disconnect_series, connect_series = track_disconnections(events_7000, country_probes)
    server_bins = bin_root_responses_per_server(root_results, country_probes)

    non_responsive_series = compute_non_responsive_bins(server_bins, country_probes)
    per_server_nonresp = compute_non_responsive_per_server_bins(server_bins, country_probes)

    plot_all_series(disconnect_series, connect_series, server_bins,
                    non_responsive_series, per_server_nonresp, country_code, 5,1, 50)


def plot_measurement_7000_only(events_7000, country, total_probes):
    offline = set()
    disconnect_series = []
    connect_series = []

    for ev in sorted(events_7000, key=lambda e: e["timestamp"]):
        ts = ev["timestamp"]
        prb_id = ev.get("prb_id")

        if ev["event"] == "disconnect":
            offline.add(prb_id)
        elif ev["event"] == "connect":
            offline.discard(prb_id)

        # Track total disconnected probes
        if not disconnect_series or disconnect_series[-1][1] != len(offline):
            disconnect_series.append((ts, len(offline)))

        # Track total connected probes
        connected_count = total_probes - len(offline)
        if not connect_series or connect_series[-1][1] != connected_count:
            connect_series.append((ts, connected_count))

    # Plotting
    plt.figure(figsize=(12, 6))

    x1 = [datetime.utcfromtimestamp(ts) for ts, _ in disconnect_series]
    y1 = [count for _, count in disconnect_series]
    plt.plot(x1, y1, label="Disconnected Probes", color="red", linewidth=1.5)

    x2 = [datetime.utcfromtimestamp(ts) for ts, _ in connect_series]
    y2 = [count for _, count in connect_series]
    plt.plot(x2, y2, label="Connected Probes", color="green", linewidth=1.5)

    plt.title(f"Measurement 7000 — Probe Connectivity ({country})")
    plt.xlabel("Time (UTC)")
    plt.ylabel("Number of Probes")
    plt.ylim(0, total_probes)
    plt.legend()
    plt.grid(True, linestyle="--", alpha=0.5)
    plt.tight_layout()
    plt.show()

def plot_offline_timeline(
    history: List[Dict],
    country_code: str,
    total_probes: int,
    root_name: str = "Not Set",
    figsize: tuple = (12, 5)
) -> None:
    """
    Plot offline_count vs timestamp and save the figure as a PDF.

    - history: list of {"timestamp": ts, "offline_count": n} (ts = POSIX seconds)
    - country_code: string used in the plot title
    - total_probes: integer, sets y-axis upper limit
    - This function saves the plot as 'figure.pdf'.
    """

    if not history:
        return

    normalized = [{"timestamp": int(h["timestamp"]), "offline_count": int(h["offline_count"])} for h in history ]
    normalized.sort(key=lambda d: d["timestamp"])

    times = [datetime.fromtimestamp(d["timestamp"], tz=timezone.utc) for d in normalized]
    counts = [d["offline_count"] for d in normalized]

    fig, ax = plt.subplots(figsize=figsize)
    ax.plot(times, counts, marker="o", linestyle="-", color="#FF6F61", linewidth=2, markersize=6, label="Offline Probes")
    ax.set_ylim(0, max(int(total_probes), max(counts) if counts else 0))
    ax.set_xlim(min(times), max(times))
    ax.set_xlabel("Time (UTC)", fontsize=18, color="#708090")
    ax.set_ylabel("Offline probes (count)", fontsize=18, color="#708090")

    # Build title conditionally: only include root if it's provided and not the placeholder
    title = f"{country_code} — Offline Timeline (Total Probes: {total_probes})"
    if root_name and root_name not in ("Not Set", ""):
        title += f" Root: {root_name}"

    ax.set_title(title, fontsize=20, color="#708090", pad=15)
    ax.grid(alpha=0.6, linestyle="--", color="#708090")
    # Larger ticks: increase label size, length and width for better readability
    ax.tick_params(axis="both", which="major", labelsize=16, colors="#708090", length=8, width=1.5)
    ax.tick_params(axis="both", which="minor", labelsize=12, colors="#708090", length=5, width=1.0)
    ax.legend(fontsize=16, loc="upper left", frameon=False)

    fig.autofmt_xdate()
    # Ensure x tick labels use the larger font as well
    plt.setp(ax.xaxis.get_majorticklabels(), rotation=0, ha='right', fontsize=16)
    plt.tight_layout()
    plt.show()


LINE_RE = re.compile(r'Country\s+([A-Z]{2})\s+had an outage from\s+(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})\s+UTC', re.IGNORECASE)

def to_unix_utc(dt_str: str) -> int:
    # dt_str example: "2025-07-19 14:00:34"
    dt = datetime.strptime(dt_str, "%Y-%m-%d %H:%M:%S")
    return int(dt.replace(tzinfo=timezone.utc).timestamp())
WINDOW = 450

def process_file(input_path: str):
    with open(input_path, 'r', encoding='utf-8') as f:
        for line in f:
            m = LINE_RE.search(line)
            if not m:
                continue
            country = m.group(1).upper()
            from_ts_str = m.group(2)
            peak_ts = to_unix_utc(from_ts_str)
            start_ts = peak_ts - WINDOW  # 15 minutes before
            end_ts = peak_ts + WINDOW    # 15 minutes after

            # call your existing analysis function
            try:
                 run_analysis(start_ts, end_ts, country)
            except NameError:
                # placeholder behavior if run_analysis isn't imported
                print(f"Would run: START_TS={start_ts} END_TS={end_ts} COUNTRY=\"{country}\"")


def plot_offline_stacked(history, key, total_probes, root_name):
    """
    Clean high-quality stacked bar plot.
    No slider, no interactivity.
    Excludes entries with type='total'.
    Shows year as last two digits in x-axis ticks.
    """

    from matplotlib.dates import DateFormatter, AutoDateLocator

    df = pd.DataFrame(history)
    if df.empty:
        print(f"No data to plot for {key} ({root_name}) after filtering.")
        return
    # Remove 'total'
    df = df[df["type"] != "total"]

    # Ensure counts are numeric (avoid accidental sets)
    df["offline_count"] = df["offline_count"].apply(
        lambda x: len(x) if isinstance(x, set) else x
    )
    df["timestamp"] = df["timestamp"].apply(
        lambda ts: datetime.utcfromtimestamp(ts)
    )
    # Pivot by timestamp + type
    pivot = df.pivot_table(
        index="timestamp",
        columns="type",
        values="offline_count",
        aggfunc="sum",
        fill_value=0
    ).sort_index()

    # Define stacking order: bottom to top
    stack_order = ["missing_rdata", "hijack", "socketerror", "senderror", "unresponsive", "timeout",]

    # Filter to only existing columns in the desired order
    stack_order = [col for col in stack_order if col in pivot.columns]

    # Color palette
    colors = {
        "hijack": "#457B9D",
        "senderror": "#F4A261",
        "socketerror": "#2A9D8F",
        "timeout": "#FF6F61",
        "unresponsive": "#585858",
        "missing_rdata": "#E9C46A",
    }

    # High resolution, clean layout
    fig = plt.figure(figsize=(22, 10), dpi=200)
    ax = plt.gca()

    x = pivot.index

    # Compute bar width based on timestamp spacing
    if len(x) > 1:
        width = (x[1] - x[0]) * 0.9
    else:
        width = pd.Timedelta(seconds=1)

    bottom = None

    # Draw stacked bars in the defined order
    for col in stack_order:
        ax.bar(
            x,
            pivot[col],
            bottom=bottom,
            width=width,
            color=colors.get(col, "#999999"),
            label=col
        )
        bottom = pivot[col] if bottom is None else bottom + pivot[col]

    # Labels and formattingmar
    ax.set_title(f"Offline Breakdown — {key} ({root_name})", fontsize=28)
    ax.set_xlabel("Timestamp", fontsize=22)
    ax.set_ylabel(f"Offline Probes (max = {total_probes})", fontsize=22)
    #ax.set_ylim(0, total_probes)
    ax.legend(fontsize=20, loc="upper right")

    # X-axis date formatting: include last two digits of year (\%y)
    ax.xaxis.set_major_locator(AutoDateLocator())
    ax.xaxis.set_major_formatter(DateFormatter('%d-%m-%y %H:%M'))

    # Increase tick label size and rotate for readability
    ax.tick_params(axis="both", which="major", labelsize=16)
    plt.setp(ax.xaxis.get_majorticklabels(), rotation=0, ha='right')

    plt.tight_layout()
    plt.show()
    #save figure
    #plt.savefig(f"offline_{key}_{root_name}.pdf", bbox_inches="tight")



if __name__ == "__main__":
    # durations = extract_durations(INPUT_PATH)
    # print(f"Parsed {len(durations)} outages")
    # plot_pdf(durations)
    # plot_duration_bins(durations)
    # plot_false_positives_by_country(INPUT_VALIDATED_PATH)
    # plot_outages_by_duration(INPUT_VALIDATED_PATH)

    START_TS =1745834400 #1738828800 # 1740506500# 1745834400 IBR
    END_TS = 1745838400 #1738839600 #1740510500  #1745838400 IBR
    COUNTRY = "PT"
    run_analysis(START_TS, END_TS, COUNTRY)
    # process_file(input_path=INPUT_PATH)
