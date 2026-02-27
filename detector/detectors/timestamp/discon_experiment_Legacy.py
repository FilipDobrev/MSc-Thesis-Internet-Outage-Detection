import random
import time
from datetime import datetime, timezone
import os
import math
import json
from collections import defaultdict, deque
from typing import Optional, Callable, List, Dict, Set

from detector.utils.graph_utils import plot_offline_timeline
from detector.utils.reporting_utils import write_country_outage_report, append_outages_to_file
from detector.utils.utils import (
    fetch_measurement_results,
    load_results_from_gzip,
    save_results_as_gzip,
    enrich_with_country,
    load_probe_country_map,
    load_probe_locations,
    read_outages, enrich_with_probe_info, map_at_timestamp_from_all_raw,
)

# ---------------------------------------------------------------------
# Configuration (changeable)
# ---------------------------------------------------------------------
PROBE_COUNTRY_ASN_MAP_PATH = r"D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\probe_country_asn_map_total.json"
PROBE_COUNTRY_MAP_PATH = r"D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\probe_country_map.json"

REPORT_FILE = r"/detector/output/outages_report_old_code.txt"
probe_info_map = load_probe_country_map(PROBE_COUNTRY_ASN_MAP_PATH)
country_map =load_probe_country_map(PROBE_COUNTRY_MAP_PATH)

asn_totals = load_probe_country_map(r'D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\probe_asn_totals.json')
probe_locations = load_probe_locations(r'D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\20250914.json')

DATA_DIR = r'D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\7000'
OUTPUT_DIR = r'D:\Uni\Master-Thesis\atlas-outage-detection\detector\output\ConnectDisconnect\LongTermAnalysis'

MEASUREMENT_ID = 7000
START_TIMESTAMP = 1739252600 #1736193000 #1738828857 begining of July  #1704067200 # 1/1/2024 00:00 #  1740032840
END_TIMESTAMP = 1742312200 #1767225600	#1738834257 Beginig of July #1725484400 # 1759276800 # 1/10/2025 00:00  #1747681840
BATCH_SECONDS = 1529800


DETECTION_PARAMS = {
    "asn": {"threshold_fraction": 0.75, "min_offline": 7},
    "country": {"threshold_fraction": 0.50, "min_offline": 7},
}

ROLLING_WINDOW_SIZE = 300
ALPHA_SHORT = 0.3
ALPHA_LONG = 0.05
ONSET_MULTIPLIER = 3
EXIT_MULTIPLIER = 1
TREND_THRESHOLD = 6.5
TREND_WINDOW = 5

# ---------------------------------------------------------------------
# Utilities (local helpers)
# ---------------------------------------------------------------------
def _compute_baseline(window: deque) -> (float, float):
    n = len(window)
    if n == 0:
        return 0.0, 0.0
    mean = sum(window) / n
    if n == 1:
        return mean, 0.0
    var = sum((x - mean) ** 2 for x in window) / n
    return mean, math.sqrt(var)


def _update_ewma(count: int, ewma_short: float, ewma_long: float):
    ewma_short = ALPHA_SHORT * count + (1 - ALPHA_SHORT) * ewma_short
    ewma_long = ALPHA_LONG * count + (1 - ALPHA_LONG) * ewma_long
    return ewma_short, ewma_long, (ewma_short - ewma_long)

def generate_preserving_value(window: deque, mean:float, std:float) -> float:
    """
    Generates a single synthetic value that preserves the current mean and std of the rolling window.
    """

    if std == 0:
        return mean

    # Solve for a value that keeps mean and std unchanged
    # Let x be the new value, r be the removed value
    # We want: new_mean = mean, new_std = std
    # Use algebraic rearrangement to solve for x

    r = window[0]  # oldest value to be removed
    n = len(window)

    sum_x = sum(window)
    sum_x2 = sum(x**2 for x in window)

    target_sum = sum_x - r + mean
    target_sum2 = sum_x2 - r**2 + std**2 * n + mean**2 - 2 * mean * r + r**2

    # Solve for synthetic value x
    synthetic = target_sum / n
    return synthetic


def generate_synthetic_value(window: deque, mean: float, std: float) -> float:
    """
    Generates a synthetic value based on the current mean and std of the rolling window.
    Fast and simple — does not perfectly preserve stats.
    """
    # Sample from a normal distribution centered at mean
    noise = random.gauss(0, std) if std > 0 else 0.0
    return mean + noise


# ---------------------------------------------------------------------
# Per-entity state container (timestamp-grouped streaming)
# ---------------------------------------------------------------------
class EntityState:
    def __init__(self, total_probes: int, threshold_fraction: float, min_offline: int, country_code: str,):
        self.country_code = country_code
        self.total_probes = int(total_probes)
        self.threshold_fraction = threshold_fraction
        self.min_offline = min_offline

        self.static_th = max(self.min_offline, math.ceil(self.total_probes * self.threshold_fraction))
        self.exit_th = max(math.ceil(self.total_probes * 0.2), math.ceil(self.static_th / 2))

        # Live state
        self.offline: Set[int] = set()

        # Timestamp grouping buffers
        self.current_ts: Optional[int] = None
        # Counter for number of events seen in the current timestamp
        self.events_in_current_ts: int = 0

        # Rolling window of per-timestamp aggregated offline counts (prior timestamps only)
        self.rolling_window: deque = deque(maxlen=ROLLING_WINDOW_SIZE)

        # EWMA (per-timestamp)
        self.ewma_short: Optional[float] = None
        self.ewma_long: Optional[float] = None

        # Creep detection
        self.trend_counter: int = 0

        # Outage handling
        self.in_outage: bool = False
        self.baseline_frozen: bool = False
        self.frozen_mean: float = 0.0
        self.frozen_std: float = 0.0

        self.current_outage: Optional[Dict] = None
        self.outages: List[Dict] = []
        self.peak_offline_probe_ids: Set[int] = set()
        self.last_event_ts: Optional[int] = None

        # History tracking per timestamp (for plotting/reporting)
        self.offline_counts_history: List[Dict] = []

    def _update_total_probes(self, new_total: int):
            self.total_probes = int(new_total)
            self.static_th = max(self.min_offline, math.ceil(self.total_probes * self.threshold_fraction))
            self.exit_th = max(math.ceil(self.total_probes * 0.2), math.ceil(self.static_th / 2))

    def _finalize_timestamp(self, ts: int, events_count: int):

        count_off = len(self.offline)
        if(len(self.rolling_window) < ROLLING_WINDOW_SIZE/6):
            self.rolling_window.append(count_off)
            return

        # EWMA update (per-timestamp)
        if self.ewma_short is None:
            self.ewma_short = float(count_off)
            self.ewma_long = float(count_off)
            trend = 0.0
        else:
            self.ewma_short, self.ewma_long, trend = _update_ewma(count_off, self.ewma_short, self.ewma_long)

        # Baseline computation:
        if not self.baseline_frozen:
            mean, std = _compute_baseline(self.rolling_window)
        else:
            mean, std = self.frozen_mean, self.frozen_std

        # Record history for plotting/reporting
        self.offline_counts_history.append({"timestamp": ts, "offline_count": count_off, "mean": mean, "std": std})

        # Trend counter using timestamp-level trend
        if trend > TREND_THRESHOLD:
            self.trend_counter += 1
        else:
            self.trend_counter = 0

        # Onset detection ...
        max_prev = max(self.rolling_window) if len(self.rolling_window) > 0 else 0
        cond_static = count_off >= self.static_th
        cond_baseline = (count_off > max_prev + ONSET_MULTIPLIER * std)
        cond_creep = (self.trend_counter >= TREND_WINDOW)

        if (not self.in_outage) and (cond_static or cond_baseline or cond_creep):
            self.in_outage = True
            self.baseline_frozen = True
            self.frozen_mean = mean
            self.frozen_std = std
            # remove the last 10% added elements from the rolling window

            while len(self.rolling_window) > 0 and self.rolling_window[-1] > mean +  std:
                self.rolling_window.pop()

            # mark which condition(s) caused the outage start
            detected_by_static = bool(cond_static)
            detected_by_baseline = bool(cond_baseline)
            detected_by_creep = bool(cond_creep)

            self.current_outage = {
                "start": ts,
                "end": None,
                "peak_offline": count_off,
                "peak_offline_ts": ts,
                "max_trend": trend,
                "peak_offline_probe_ids": set(self.offline),
                "mean": mean,
                "std": std,
                "detected_by_static": detected_by_static,
                "detected_by_baseline": detected_by_baseline,
                "detected_by_creep": detected_by_creep,
            }
            self.peak_offline_probe_ids = set(self.offline)

        if self.in_outage and self.current_outage is not None:
            if count_off > self.current_outage["peak_offline"]:
                self.current_outage["peak_offline"] = count_off
                self.current_outage["peak_offline_ts"] = ts
                self.current_outage["peak_offline_probe_ids"] = set(self.offline)

            self.current_outage["max_trend"] = max(self.current_outage.get("max_trend", 0.0), trend)

            cond_static_exit = count_off < self.exit_th
            cond_baseline_exit = count_off < (self.frozen_mean + EXIT_MULTIPLIER * self.frozen_std)
            cond_trend_exit = trend < TREND_THRESHOLD

            if cond_static_exit or (cond_baseline_exit and cond_trend_exit):
                self.current_outage["end"] = ts
                self.outages.append(self.current_outage)
                self.in_outage = False
                self.baseline_frozen = False
                self.frozen_mean = 0.0
                self.frozen_std = 0.0
                self.current_outage = None
                self.trend_counter = 0

        if not self.baseline_frozen:
            self.rolling_window.append(count_off)

    def feed(self, ev: Dict):
        ts = ev["timestamp"]
        self.last_event_ts = ts

        # if self.current_ts is not None and ts > self.current_ts + 1:
        #     gap = ts - self.current_ts - 1
        #     mean = 0.0
        #     std = 0.0
        #     if(len(self.rolling_window) > 0):
        #         mean = sum(self.rolling_window) / len(self.rolling_window)
        #         variance = sum((x - mean) ** 2 for x in self.rolling_window) / len(self.rolling_window)
        #         std = math.sqrt(variance)
        #     for _ in range(gap):
        #         if len(self.rolling_window) >= ROLLING_WINDOW_SIZE:
        #             self.rolling_window.popleft()
        #         #synthetic_val = generate_preserving_value(self.rolling_window, mean, std)
        #         synthetic_val = generate_synthetic_value(self.rolling_window, mean, std)
        #         self.rolling_window.append(synthetic_val)

        if (self.current_ts is not None) and (ts != self.current_ts):
            # if self.events_in_current_ts > 2:
            #     print(f"Timestamp {self.current_ts} for {self.country_code} had {self.events_in_current_ts} events")
            prev_ts = self.current_ts
            # pass the events count for the previous timestamp
            self._finalize_timestamp(prev_ts, self.events_in_current_ts)
            self.events_in_current_ts = 0

        if self.current_ts is None or ts != self.current_ts:
            self.current_ts = ts

        self.events_in_current_ts += 1
        prb_id = int(ev["prb_id"])
        if ev["event"] == "disconnect":
            self.offline.add(prb_id)
        elif ev["event"] == "connect":
            self.offline.discard(prb_id)

    def finalize(self):
        if self.current_ts is not None:
            if self.events_in_current_ts > 2:
                print(f"Timestamp {self.current_ts} for {self.country_code} had {self.events_in_current_ts} events")
            self._finalize_timestamp(self.current_ts, self.events_in_current_ts)
            self.events_in_current_ts = 0

        if self.in_outage and self.current_outage is not None:
            end_ts = self.last_event_ts if self.last_event_ts is not None else int(datetime.now(timezone.utc).timestamp())
            self.current_outage["end"] = end_ts
            self.outages.append(self.current_outage)
            self.in_outage = False
            self.current_outage = None

        serial_outages = []
        for o in self.outages:
            o_copy = dict(o)
            if isinstance(o_copy.get("peak_offline_probe_ids"), set):
                o_copy["peak_offline_probe_ids"] = list(o_copy["peak_offline_probe_ids"])
            serial_outages.append(o_copy)

        #print(f"Entity {self.country_code}: Detected {len(serial_outages)} outages")
        countries_to_check = ["IR", "ES", "PH", "US", "NL"]
        if (self.country_code in countries_to_check):
            print(self.total_probes, " ", self.country_code)
            plot_offline_timeline(self.offline_counts_history, self.country_code, self.total_probes)
        return serial_outages

# ---------------------------------------------------------------------
# DetectorStream: orchestrates ASN + country processing
# ---------------------------------------------------------------------
class DetectorStream:
    def __init__(self, country_map: Dict[str, str], asn_totals: Dict[str, int], detection_params: Dict):
        self.asn_totals = {str(k): int(v) for k, v in asn_totals.items()}
        self.detection_params = detection_params
        self.country_probe_ids = defaultdict(set)
        for prb_id, country in country_map.items():
            #country = info.get("country", "XX")  # default if missing
            self.country_probe_ids[country].add(int(prb_id))

        # States
        self.asn_states: Dict[str, EntityState] = {}
        self.country_states: Dict[str, EntityState] = {}

        # Distribution: key = events-per-timestamp, value = number of timestamps observed
        self.timestamp_count_dist: Dict[int, int] = defaultdict(int)

        # Outage counters across all entities (will be aggregated at finalize)
        self.outage_counters = {"static": 0, "baseline": 0, "creep": 0, "total": 0}

    def _register_timestamp_count(self, country_code: str, ev_count: int):
        # ev_count can be 0,1,2,3,...
        self.timestamp_count_dist[int(ev_count)] += 1

    def _get_or_create_asn_state(self, asn: str) -> EntityState:
        key = str(asn)
        if key not in self.asn_states:

            total_probes = self.asn_totals.get(key, 0)
            params = self.detection_params["asn"]
            self.asn_states[key] = EntityState(total_probes=total_probes,
                                               threshold_fraction=params["threshold_fraction"],
                                               min_offline=params["min_offline"],
                                               country_code=key,)
        return self.asn_states[key]

    def _get_or_create_country_state(self, cc: str) -> EntityState:
        key = str(cc)
        if key not in self.country_states:
            total_probes = len(self.country_probe_ids.get(key, []))
            params = self.detection_params["country"]
            self.country_states[key] = EntityState(total_probes=total_probes,
                                                   threshold_fraction=params["threshold_fraction"],
                                                   min_offline=params["min_offline"],
                                                   country_code=key,)
        return self.country_states[key]

    def _update_country_map(self, country_map: Dict[str, str]):
        self.country_probe_ids = defaultdict(set)
        for prb_id, country in country_map.items():
            #country = info.get("country", "XX")  # default if missing
            self.country_probe_ids[country].add(int(prb_id))
        #update for every state
        for cc, state in self.country_states.items():
            total_probes = len(self.country_probe_ids.get(cc, []))
            state._update_total_probes(total_probes)


    def feed_event(self, ev: Dict):

        country_key = str(ev.get("country", "unknown"))
        total_probes = len(self.country_probe_ids.get(country_key, []))

        if total_probes < 7:
            return
        country_state = self._get_or_create_country_state(country_key)
        country_state.feed(ev)

        if(ev["asn"] is None):
            print(f"{ev.get("asn")}  probe: {str(ev.get("prb_id"))}")
            print(ev)
        elif(ev["asn"] == "13335"):
            print(f"{ev.get("asn")}  probe: {str(ev.get("prb_id"))}")
        asn_state = self._get_or_create_asn_state(ev.get("asn", "unknown"))
        asn_state.feed(ev)

    def finalize(self):
        print(f"Finalizing {len(self.country_states)} country states")
        final = {"asn": {}, "country": {}}
        for asn, state in self.asn_states.items():
            final["asn"][asn] = state.finalize()
        for cc, state in self.country_states.items():
            final["country"][cc] = state.finalize()

        # Print the accumulated distribution
        # print("Per-timestamp event-count distribution (events -> #timestamps):")
        # print(dict(self.timestamp_count_dist))

        # Aggregate outage detection reason counts across all states (ASN + country)
        # self.outage_counters = {"static": 0, "baseline": 0, "creep": 0, "total": 0}
        # for state in list(self.asn_states.values()) + list(self.country_states.values()):
        #     for o in state.outages:
        #         if o.get("detected_by_static"):
        #             self.outage_counters["static"] += 1
        #         if o.get("detected_by_baseline"):
        #             self.outage_counters["baseline"] += 1
        #         if o.get("detected_by_creep"):
        #             self.outage_counters["creep"] += 1
        #         self.outage_counters["total"] += 1
        #
        # print("Outage detection counts:")
        # print(f"  static: {self.outage_counters['static']}")
        # print(f"  baseline: {self.outage_counters['baseline']}")
        # print(f"  creep: {self.outage_counters['creep']}")
        # print(f"  total outages: {self.outage_counters['total']}")

        return final


# ---------------------------------------------------------------------
# Main runner: streams events from files into DetectorStream
# ---------------------------------------------------------------------
def main():
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    countries_tmp = os.path.join(OUTPUT_DIR, "countries.tmp")
    asns_tmp = os.path.join(OUTPUT_DIR, "asns.tmp")
    report_path = os.path.join(OUTPUT_DIR, "outages_report.txt")
    #country_map = map_at_timestamp_from_all_raw(START_TIMESTAMP, "country_code")

    # Clear temp files
    for tmp in [countries_tmp, asns_tmp, report_path]:
        open(tmp, "w").close()

    detector = DetectorStream(country_map=country_map, asn_totals=asn_totals, detection_params=DETECTION_PARAMS)

    start = START_TIMESTAMP
    print(f"Starting processing from {START_TIMESTAMP} to {END_TIMESTAMP}")
    while start < END_TIMESTAMP:
        end = min(start + BATCH_SECONDS, END_TIMESTAMP)
        print(f"Fetching results for 7000 from {start} to {end}…")
        filename = f'7000_{start}_{end}.json.gz'
        file_path = os.path.join(DATA_DIR, filename)
        events = None

        if os.path.exists(file_path):
            events = load_results_from_gzip(file_path)
            enrich_with_probe_info(events, probe_info_map)
        else:
            events = fetch_measurement_results(MEASUREMENT_ID, start, end)
            enrich_with_probe_info(events, probe_info_map)
            save_results_as_gzip(events, file_path)

        # Stream events one by one into detector (ensure they are sorted)
        for ev in sorted(events, key=lambda e: e["timestamp"]):
            detector.feed_event(ev)

        start = end
        # country_map = map_at_timestamp_from_all_raw(start, "country_code")
        # detector._update_country_map(country_map)

    # Finalize and write reports once
    summary = detector.finalize()

    # Print total possible timestamps (every second between START_TIMESTAMP and END_TIMESTAMP)
    total_possible_timestamps = END_TIMESTAMP - START_TIMESTAMP
    print(f"Total possible timestamps: {total_possible_timestamps}")

    # Print the aggregated distribution collected on the detector
    print("Aggregated timestamp event-count distribution:", dict(detector.timestamp_count_dist))

    # Append to tmp files using existing helper
    append_outages_to_file(summary["country"], countries_tmp, "country")
    append_outages_to_file(summary["asn"], asns_tmp, "asn")

    countries = read_outages(countries_tmp)
    asns = read_outages(asns_tmp)
    write_country_outage_report({"country": summary["country"], "asn": summary["asn"]}, report_path)

    print(f"Wrote country outage report to {report_path}")


if __name__ == "__main__":
    start_time = time.time()
    main()
    elapsed = time.time() - start_time
    print(f"Main finished in {elapsed:.2f} seconds")