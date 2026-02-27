import re
import time
from datetime import datetime, timezone
import os
import math
import json
from collections import defaultdict, deque
from typing import List, Dict, Set, Optional

from detector.utils.graph_utils import plot_offline_timeline
from detector.utils.probe_fetcher import get_probe_stats_for_date
from detector.utils.reporting_utils import write_country_outage_report, append_outages_to_file
from detector.utils.utils import (
    fetch_measurement_results,
    load_results_from_gzip,
    save_results_as_gzip,
    enrich_with_country,
    load_probe_country_map,
    load_probe_locations,
    read_outages, filter_outages_if_repeated_threshold, filter_outages_by_duration,
)

# ---------------------------------------------------------------------
# Configuration (changeable)
# ---------------------------------------------------------------------
# Compute project root relative to this file (detector/detectors/timestamp/)
_THIS_DIR = os.path.dirname(os.path.abspath(__file__))
_PROJECT_ROOT = os.path.normpath(os.path.join(_THIS_DIR, os.pardir, os.pardir, os.pardir))
_DATA_DIR = os.path.join(_PROJECT_ROOT, "detector", "data")

PROBE_COUNTRY_ASN_MAP_PATH = os.path.join(_DATA_DIR, "asn_v4_country_total.json")
PROBE_COUNTRY_MAP_PATH = os.path.join(_DATA_DIR, "probe_country_map.json")

probe_info_map = load_probe_country_map(PROBE_COUNTRY_ASN_MAP_PATH)
country_map = load_probe_country_map(PROBE_COUNTRY_MAP_PATH)
asn_totals = load_probe_country_map(os.path.join(_DATA_DIR, "probe_asn_totals.json"))
probe_locations = load_probe_locations(os.path.join(_DATA_DIR, "20250914.json"))

DATA_DIR = os.path.join(_DATA_DIR, "7000")
OUTPUT_DIR = os.path.join(_PROJECT_ROOT, "detector", "output", "ConnectDisconnect", "LongTermAnalysis")

MEASUREMENT_ID = 7000
START_TIMESTAMP = 1734663200 #1734663200 End of 2024
END_TIMESTAMP = 1737722800 #1767225600	End of 2025
BATCH_SECONDS = 1529800

DETECTION_PARAMS = {
    "asn": {"threshold_fraction": 0.75, "min_offline": 15},
    "country": {"threshold_fraction": 0.50, "min_offline": 7},
}

ROLLING_WINDOW_SIZE = 600
ALPHA_SHORT = 0.3
ALPHA_LONG = 0.05
ONSET_MULTIPLIER = 3
EXIT_MULTIPLIER = 1
TREND_THRESHOLD = 1.0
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


# ---------------------------------------------------------------------
# Per-entity state container
# ---------------------------------------------------------------------
class EntityState:
    def __init__(self, total_probes: int, threshold_fraction: float, min_offline: int, country_code: str):
        self.country_code = country_code
        self.total_probes = int(total_probes)
        self.threshold_fraction = threshold_fraction
        self.min_offline = min_offline

        self.static_th = max(self.min_offline, math.ceil(self.total_probes * self.threshold_fraction))
        self.exit_th = max(math.ceil(self.total_probes * 0.2), math.ceil(self.static_th / 2))
       # print(f"EntityState initialized with total_probes={self.total_probes}, threshold_fraction={self.threshold_fraction}, min_offline={self.min_offline}, static_th={self.static_th}, exit_th={self.exit_th}, total_probes={self.total_probes}")


        self.offline: Set[int] = set()
        self.rolling_window: deque = deque(maxlen=ROLLING_WINDOW_SIZE)
        self.ewma_short: Optional[float] = None
        self.ewma_long: Optional[float] = None
        self.trend_counter: int = 0

        self.in_outage: bool = False
        self.baseline_frozen: bool = False
        self.frozen_mean: float = 0.0
        self.frozen_std: float = 0.0

        self.current_outage: Optional[Dict] = None
        self.outages: List[Dict] = []
        self.peak_offline_probe_ids: Set[int] = set()
        self.last_event_ts: Optional[int] = None
        self.offline_counts_history: List[Dict] = []

    def feed(self, ev: Dict):
        # Update timestamp
        ts = ev["timestamp"]
        self.last_event_ts = ts

        prb_id = int(ev["prb_id"])

        # Update offline set
        if ev["event"] == "disconnect":
            self.offline.add(prb_id)
        elif ev["event"] == "connect":
            self.offline.discard(prb_id)

        count_off = len(self.offline)
        if (len(self.rolling_window) < ROLLING_WINDOW_SIZE / 5):
            self.rolling_window.append(count_off)
            return

        # Update EWMA
        if self.ewma_short is None:
            self.ewma_short = self.ewma_long = float(count_off)
            trend = 0.0
        else:
            self.ewma_short, self.ewma_long, trend = _update_ewma(count_off, self.ewma_short, self.ewma_long)

        # Rolling baseline (unless frozen)
        if not self.baseline_frozen:
            self.rolling_window.append(count_off)
            mean, std = _compute_baseline(self.rolling_window)
        else:
            mean, std = self.frozen_mean, self.frozen_std

        self.offline_counts_history.append({"timestamp": ts, "offline_count": count_off, "mean": mean, "std": std})

        # Trend counter
        if trend > TREND_THRESHOLD:
            self.trend_counter += 1
        else:
            self.trend_counter = 0


        # Onset detection
        cond_static = count_off >= self.static_th
        cond_baseline = (count_off > mean + ONSET_MULTIPLIER * std) #max(self.rolling_window)
        cond_creep = (self.trend_counter >= TREND_WINDOW)

        if (not self.in_outage) and (cond_static or cond_baseline or cond_creep):
            #
            # onset_type = ""
            # if (cond_static):
            #     onset_type = "static"
            # elif (cond_baseline):
            #     onset_type = "baseline"
            # else:
            #     onset_type = "creep"
            # print(f"Onset detected at {ts} (type: {onset_type})")
            # Start outage
            self.in_outage = True
            self.baseline_frozen = True
            self.frozen_mean = mean
            self.frozen_std = std
            self.current_outage = {
                "start": ts,
                "end": None,
                "peak_offline": count_off,
                "peak_offline_ts": ts,
                "max_trend": trend,
                "peak_offline_probe_ids": set(self.offline),
                "mean": mean,
                "std": std,
                "total_probes": self.total_probes,
            }
            self.peak_offline_probe_ids = set(self.offline)

        # If in outage: update peak tracking and check recovery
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
                # End outage
                self.current_outage["end"] = ts
                self.current_outage["total_probes"] = self.total_probes
                # set current outage end reason
                self.outages.append(self.current_outage)
                # Reset outage state
                self.in_outage = False
                self.baseline_frozen = False
                self.frozen_mean = 0.0
                self.frozen_std = 0.0
                self.current_outage = None
                self.trend_counter = 0

    def finalize(self):
        # Close any open outage using last_event_ts as end
        if self.in_outage and self.current_outage is not None:
            end_ts = self.last_event_ts if self.last_event_ts is not None else int(datetime.now(timezone.utc).timestamp())
            self.current_outage["end"] = end_ts
            self.outages.append(self.current_outage)
            self.in_outage = False
            self.current_outage = None

        # Convert probe id sets to lists for serialization
        serial_outages = []
        for o in self.outages:
            o_copy = dict(o)
            # convert sets to lists
            if isinstance(o_copy.get("peak_offline_probe_ids"), set):
                o_copy["peak_offline_probe_ids"] = list(o_copy["peak_offline_probe_ids"])
            serial_outages.append(o_copy)
        # print(f"Entity {self.country_code}: Detected {len(serial_outages)} outages")
        countries_to_check = ["PT", "ES", "IR", "PH", "US"]
        if (self.country_code in countries_to_check):
            plot_offline_timeline(self.offline_counts_history, self.country_code, self.total_probes)
        return serial_outages


# ---------------------------------------------------------------------
# DetectorStream: orchestrates ASN + country processing
# ---------------------------------------------------------------------
class DetectorStream:
    def __init__(self, country_map: Dict[str, int], asn_totals: Dict[str, int], detection_params: Dict):
        self.asn_totals = {str(k): int(v) for k, v in asn_totals.items()}
        self.detection_params = detection_params
        self.country_totals = country_map

        # States
        self.asn_states: Dict[str, EntityState] = {}
        self.country_states: Dict[str, EntityState] = {}

    def _get_or_create_asn_state(self, asn: str) -> EntityState:
        key = str(asn)
        if key not in self.asn_states:
            total_probes = self.asn_totals.get(key, 0)
            if(key == '215887' or key == '58224'):
                print(f'ASN {key} has total_probes={total_probes}')
            params = self.detection_params["asn"]
            self.asn_states[key] = EntityState(total_probes=total_probes,
                                              threshold_fraction=params["threshold_fraction"],
                                              min_offline=params["min_offline"],
                                               country_code=key)
        return self.asn_states[key]

    def _get_or_create_country_state(self, cc: str) -> EntityState:
        key = str(cc)
        if key not in self.country_states:
            total_probes = self.country_totals.get(key, 0)
            params = self.detection_params["country"]
            self.country_states[key] = EntityState(total_probes=total_probes,
                                                  threshold_fraction=params["threshold_fraction"],
                                                  min_offline=params["min_offline"],
                                                   country_code=key)
        return self.country_states[key]

    def _update_country_totals(self, country_map_totals: Dict[str, int]):
        self.country_totals = country_map_totals
        for cc, total in country_map_totals.items():
            if cc in self.country_states:
                self.country_states[cc].total_probes = total
                # Recalculate static and exit thresholds
                params = self.detection_params["country"]
                self.country_states[cc].static_th = max(params["min_offline"], math.ceil(total * params["threshold_fraction"]))
                self.country_states[cc].exit_th = max(math.ceil(total * 0.2), math.ceil(self.country_states[cc].static_th / 2))

    def feed_event(self, ev: Dict):
        # Normalize keys and ensure minimal fields
        # Expect ev to have: prb_id (or prb_id), timestamp, event, asn, country_code
        # adapt if key names differ
        if "prb_id" not in ev and "prbId" in ev:
            ev["prb_id"] = ev.pop("prbId")
        if "asn" not in ev and "as" in ev:
            ev["asn"] = ev["as"]

        # Feed ASN channel ENABLE ASN detection
        # asn_key = str(ev.get("asn", "unknown"))
        # asn_state = self._get_or_create_asn_state(asn_key)
        # asn_state.feed(ev)
        # Feed country channel

        country_key = str(ev.get("country_code", "unknown"))
        total_probes = self.country_totals.get(country_key, 0)
        if total_probes < 7:
            return
        country_state = self._get_or_create_country_state(country_key)
        country_state.feed(ev)

    def finalize(self):
        #print total countr ystates
        print(f"Finalizing {len(self.country_states)} country states")
        final = {"asn": {}, "country": {}}
        # finalize ASN
        for asn, state in self.asn_states.items():
            final["asn"][asn] = state.finalize()
        # finalize country
        for cc, state in self.country_states.items():
            final["country"][cc] = state.finalize()
        return final


# ---------------------------------------------------------------------
# Main runner: streams events from files into DetectorStream
# ---------------------------------------------------------------------
def main():
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    report_path = os.path.join(OUTPUT_DIR, "outages_report.txt")

    # Clear temp files
    for tmp in [report_path]:
        open(tmp, "w").close()

    (country_map_totals, asn_map) = get_probe_stats_for_date(START_TIMESTAMP)

    detector = DetectorStream(country_map=country_map_totals, asn_totals=asn_map, detection_params=DETECTION_PARAMS)

    start = START_TIMESTAMP
    while start < END_TIMESTAMP:
        end = min(start + BATCH_SECONDS, END_TIMESTAMP)
        print(f"Processing {start} to {end}")
        filename = f'events_{start}_{end}.json.gz'
        file_path = os.path.join(DATA_DIR, filename)
        events = None

        if os.path.exists(file_path):
            events = load_results_from_gzip(file_path)
            enrich_with_country(events, country_map)
        else:
            events = fetch_measurement_results(MEASUREMENT_ID, start, end)
            enrich_with_country(events, country_map)
            save_results_as_gzip(events, file_path)

        # Stream events one by one into detector (ensure they are sorted)
        for ev in sorted(events, key=lambda e: e["timestamp"]):
            detector.feed_event(ev)

        start = end

    # Finalize and write reports once
    summary = detector.finalize()

    write_country_outage_report({"country": summary["country"], "asn": summary["asn"]}, report_path)

    print(f"Wrote country outage report to {report_path}")


if __name__ == "__main__":
    start_time = time.time()
    main()
    elapsed = time.time() - start_time
    print(f"Main finished in {elapsed:.2f} seconds")

    input_file = os.path.join(OUTPUT_DIR, "outages_report.txt")
    output_file = os.path.join(OUTPUT_DIR, "outages_report_filtered.txt")

    filter_outages_if_repeated_threshold(input_file, output_file)

    input_path = os.path.join(OUTPUT_DIR, "outages_report_filtered.txt")
    output_path = os.path.join(OUTPUT_DIR, "outages_report_filtered_4mins.txt")
    filter_outages_by_duration(input_path, output_path)