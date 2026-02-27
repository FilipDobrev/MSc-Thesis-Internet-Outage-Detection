import cProfile
import concurrent.futures
import gzip
import pstats
import random
import time
from datetime import datetime, timezone
import os
import math
from collections import defaultdict, deque
from typing import Optional, Callable, List, Dict, Set
import re

from detector.utils.graph_utils import plot_offline_timeline, plot_offline_stacked
from detector.utils.reporting_utils import write_country_outage_report, append_outages_to_file
from detector.utils.utils import (
    fetch_measurement_results,
    load_results_from_gzip,
    save_results_as_gzip,
    enrich_with_probe_info,
    load_probe_country_map,
    load_probe_locations,
    read_outages, map_at_timestamp_from_all_raw, fetch_and_save_all_probes_raw,
    count_countries_from_probe_ids,
)

# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------
_THIS_DIR = os.path.dirname(os.path.abspath(__file__))
_PROJECT_ROOT = os.path.normpath(os.path.join(_THIS_DIR, os.pardir, os.pardir, os.pardir))
_DATA_DIR = os.path.join(_PROJECT_ROOT, "detector", "data")

PROBE_COUNTRY_ASN_MAP_PATH = os.path.join(_DATA_DIR, "asn_v4_country_total.json")
PROBE_COUNTRY_MAP_PATH = os.path.join(_DATA_DIR, "probe_country_map.json")

REPORT_FILE = os.path.join(_PROJECT_ROOT, "detector", "output", "outages_report_dns_roots_stream.txt")

probe_info_map = load_probe_country_map(PROBE_COUNTRY_ASN_MAP_PATH)
country_map = load_probe_country_map(PROBE_COUNTRY_MAP_PATH)
asn_totals = load_probe_country_map(os.path.join(_DATA_DIR, "probe_asn_totals.json"))
probe_locations = load_probe_locations(os.path.join(_DATA_DIR, "20250914.json"))

DATA_DIR = os.path.join(_DATA_DIR, "roots")
OUTPUT_DIR = os.path.join(_PROJECT_ROOT, "detector", "output", "DNSRoots", "StreamAnalysis")

ROOT_RDATA_REGEX = {
    "A-root": r"^nnn1-[a-z0-9]+(?:-[a-z0-9]+)*$",
    "B-root": r"^b[0-9]+-[a-z0-9]+$",
    "K-root": r"^ns[0-9]\.[a-z]{2}-[a-z]{3}\.k\.ripe\.net$",
}

ROOT_SERVER_MEASUREMENTS = {
    # "A-root": 10309,
    "B-root": 10310,
    # "B-rootV6": 11310,
    # "G-root": 10314,
    "K-root": 10301,
}

START_TIMESTAMP = 1745820822#1740438000 #1735686000 #1750120000  #1745700822 IBR 1448751433   1765301200
END_TIMESTAMP = 1745830822 #1740956400 #1767222000 #1750130000 #	1746000822 IBR 1747700822   1448971433
BATCH_SECONDS = 10000 #86400
BUCKET_SECONDS = 240

DETECTION_PARAMS = {
    "asn": {"threshold_fraction": 1, "min_offline": 7},
    "country": {"threshold_fraction": 1, "min_offline": 7},
}

ROLLING_WINDOW_SIZE = 600
FILL_ROLLING_WINDOW_FRACTION = 0.3
ALPHA_SHORT = 0.3
ALPHA_LONG = 0.05
ONSET_MULTIPLIER = 3
EXIT_MULTIPLIER = 1
EXIT_THRESHOLD_FRACTION = 0.3
TREND_THRESHOLD = 1
TREND_WINDOW = 5

# NEW: World (destination-side) detection threshold
WORLD_THRESHOLD_FRACTION = 0.5  # 50% of total probes experiencing timeouts


# ---------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------

def is_valid_rdata(root_name, rdata):
    pattern = ROOT_RDATA_REGEX.get(root_name)
    if not pattern:
        return True
    return bool(re.match(pattern, rdata))


def _compute_baseline(window: deque) -> (float, float):
    n = len(window)
    if n == 0:
        return 0.0, 0.0
    mean = sum(window) / n
    if n == 1:
        return mean, 0.0
    var = sum((x - mean) ** 2 for x in window) / n
    return mean, math.sqrt(var)


def _update_ewma(count: float, ewma_short: float, ewma_long: float):
    ewma_short = ALPHA_SHORT * count + (1 - ALPHA_SHORT) * ewma_short
    ewma_long = ALPHA_LONG * count + (1 - ALPHA_LONG) * ewma_long
    return ewma_short, ewma_long, (ewma_short - ewma_long)


# ---------------------------------------------------------------------
# EntityState (REFACTORED: handles both regular entities and WORLD)
# ---------------------------------------------------------------------
class EntityState:
    def __init__(self, threshold_fraction: float, min_offline: int, key: str, probe_ids: set, root_name: str):
        self.root_name = root_name
        self.key = key
        self.probe_ids = probe_ids
        self.total_probes = len(probe_ids)
        self.threshold_fraction = threshold_fraction
        self.min_offline = min_offline

        # Check if this is the WORLD entity
        self.is_world = (key == "WORLD")

        # Set thresholds based on entity type
        if self.is_world:
            self.static_th = max(50, math.ceil(self.total_probes * WORLD_THRESHOLD_FRACTION))
            print("world static th:", self.static_th)
            self.exit_th = 1 #max(math.ceil(self.total_probes * 0.2), math.ceil(self.static_th / 2))
        else:
            self.static_th = max(self.min_offline, math.ceil(self.total_probes * self.threshold_fraction))
            self.exit_th = min(math.ceil(self.total_probes * EXIT_THRESHOLD_FRACTION), math.ceil(self.static_th / 2))

        self.rolling_window: deque = deque(maxlen=ROLLING_WINDOW_SIZE)
        self.ewma_short: Optional[float] = None
        self.ewma_long: Optional[float] = None
        self.trend_counter: int = 0

        self.in_outage: bool = False
        self.baseline_frozen: bool = False
        self.frozen_mean: float = 0.0
        self.frozen_std: float = 0.0
        self.mean: float = 0.0
        self.std: float = 0.0

        self.current_outage: Optional[Dict] = None
        self.outages: List[Dict] = []
        self.last_bucket_ts: Optional[int] = None

        self.current_bucket_index: Optional[int] = None
        self.bucket_total: int = 0
        self.bucket_success: int = 0
        self.bucket_online_ids: Set[int] = set()

        # Track all error types (for both regular and WORLD)
        self.hijacked_probe_ids: Set[int] = set()
        self.missing_rdata_probe_ids: Set[int] = set()
        self.timedout_probe_ids: Set[int] = set()
        self.socketerror_probe_ids: Set[int] = set()
        self.senderror_probe_ids: Set[int] = set()

        self.offline_counts_history: List[Dict] = []
        self.hijack_counter: Dict[str, int] = defaultdict(int)

    def _update_probe_ids(self, probe_ids: set):
        self.probe_ids = probe_ids
        self.total_probes = len(probe_ids)
        if self.is_world:
            self.static_th = max(50, math.ceil(self.total_probes * WORLD_THRESHOLD_FRACTION))
            self.exit_th = 1 #max(math.ceil(self.total_probes * 0.2), math.ceil(self.static_th / 2))
        else:
            self.static_th = max(self.min_offline, math.ceil(self.total_probes * self.threshold_fraction))
            self.exit_th = min(math.ceil(self.total_probes * EXIT_THRESHOLD_FRACTION), math.ceil(self.static_th / 2))

    def feed(self, ev: Dict):

        ts = int(ev["timestamp"])
        bucket_index = self._compute_bucket_index(ts)

        if self.current_bucket_index is None:
            self.current_bucket_index = bucket_index

        if bucket_index > self.current_bucket_index:
            self._rollover_bucket()
            self.current_bucket_index = bucket_index

        self.bucket_total += 1
        prb_id = int(ev.get("prb_id", -1))

        # Handle errors (track for both regular and WORLD)
        if "error" in ev:
            self._record_error(ev["error"], prb_id)
            return

        # For WORLD, we don't care about hijacks/missing RDATA for detection
        # But for regular entities, these matter
        if not self.is_world:
            ans = ev.get("result", {}).get("answers", [])
            rdata = ans[0]["RDATA"][0] if ans and ans[0].get("RDATA") else None
            if rdata is None:
                self.missing_rdata_probe_ids.add(prb_id)
                return
            elif not is_valid_rdata(self.root_name, rdata) and not self.is_world:
                self.hijack_counter[rdata] += 1
                self.hijacked_probe_ids.add(prb_id)
                return

        # Record success
        self._record_success(prb_id)

    def _compute_bucket_index(self, ts: int) -> int:
        idx = (ts - START_TIMESTAMP) // BUCKET_SECONDS
        return max(idx, 0)

    def _rollover_bucket(self):
        bucket_ts = START_TIMESTAMP + self.current_bucket_index * BUCKET_SECONDS
        self._finalize_bucket(bucket_ts)

        self.bucket_total = 0
        self.bucket_success = 0
        self.bucket_online_ids.clear()
        self.hijacked_probe_ids.clear()
        self.missing_rdata_probe_ids.clear()
        self.timedout_probe_ids.clear()
        self.socketerror_probe_ids.clear()
        self.senderror_probe_ids.clear()

    def _record_error(self, err: Dict, prb_id: int):
        err_type = list(err.keys())[0]
        if err_type == "timeout":
            self.timedout_probe_ids.add(prb_id)
        elif err_type == "socket":
            self.socketerror_probe_ids.add(prb_id)
        elif err_type == "senderror":
            self.senderror_probe_ids.add(prb_id)

    def _record_success(self, prb_id: int):
        self.bucket_success += 1
        self.bucket_online_ids.add(prb_id)

    def _finalize_bucket(self, bucket_ts: int):
        # Initialize rolling window
        if len(self.rolling_window) < ROLLING_WINDOW_SIZE * FILL_ROLLING_WINDOW_FRACTION:
            if self.is_world:
                self.rolling_window.append(float(len(self.timedout_probe_ids)))
            else:
                offline_probe_ids = self.probe_ids - self.bucket_online_ids
                self.rolling_window.append(float(len(offline_probe_ids)))
            return

        # MAIN DIFFERENCE: What counts as "problematic"?
        if self.is_world:
            # WORLD: problematic = timeouts only
            problematic_probe_ids = self.timedout_probe_ids
            count_off = len(self.timedout_probe_ids)
        else:
            # Regular: problematic = total offline
            problematic_probe_ids = self.probe_ids - self.bucket_online_ids
            count_off = len(problematic_probe_ids)

        # Calculate individual error type counts (for plotting/history)
        offline_hijacked = len(self.hijacked_probe_ids)
        offline_timedout = len(self.timedout_probe_ids)
        offline_socketerror = len(self.socketerror_probe_ids)
        offline_senderror = len(self.senderror_probe_ids)
        offline_missing_rdata = len(self.missing_rdata_probe_ids)

        if self.is_world:
            # For WORLD, non-responsive = non-timeout errors
            offline_nonresponsive = 0
        else:
            # For regular, calculate true non-responsive
            unresponsive_set = self.probe_ids - self.bucket_online_ids - self.hijacked_probe_ids - self.timedout_probe_ids - self.socketerror_probe_ids - self.senderror_probe_ids - self.missing_rdata_probe_ids
            offline_nonresponsive = len(unresponsive_set)
            # problematic_probe_ids = offline_nonresponsive

        # EWMA update
        if self.ewma_short is None:
            self.ewma_short = count_off
            self.ewma_long = count_off
            trend = 0.0
        else:
            self.ewma_short, self.ewma_long, trend = _update_ewma(count_off, self.ewma_short, self.ewma_long)

        # Baseline computation
        if not self.baseline_frozen:
            mean, std = _compute_baseline(self.rolling_window)
        else:
            mean, std = self.frozen_mean, self.frozen_std

        std = max(std, 0.67)
        self.std = std
        self.mean = mean

        history_entries = [
            (offline_hijacked, "hijack"),
            (offline_socketerror, "socketerror"),
            (offline_senderror, "senderror"),
            (offline_timedout, "timeout"),
            (offline_nonresponsive, "unresponsive"),
            (offline_missing_rdata, "missing_rdata"),
            (count_off, "total")
        ]


        self.offline_counts_history.extend([
            {"timestamp": bucket_ts, "offline_count": count, "mean": mean, "std": std, "type": err_type}
            for count, err_type in history_entries
        ])

        # Trend counter
        if trend > 2*std:
            self.trend_counter += 1
        else:
            self.trend_counter = 0

        # Onset detection
        max_prev = max(self.rolling_window) if len(self.rolling_window) > 0 else 0.0
        cond_static = count_off >= self.static_th
        cond_baseline = (count_off > mean + ONSET_MULTIPLIER * std)
        cond_creep = (self.trend_counter >= TREND_WINDOW)

        # if (self.key == "RE" and count_off > 13):
        #     print(
        #         f"[{self.root_name}] RE OUTAGE DETECTED at {bucket_ts}: {count_off} timeouts (baseline: {mean:.1f}±{std:.1f}), cond_baseline: {cond_baseline}")

        if (not self.in_outage) and (cond_static or cond_baseline or cond_creep):
            self.in_outage = True
            self.baseline_frozen = True
            self.frozen_mean = mean
            self.frozen_std = std


            reason = "None"

            if cond_static:
                reason = "static"
            elif cond_baseline:
                reason = "baseline"
            elif cond_creep:
                reason = "creep"

            while len(self.rolling_window) > 0 and self.rolling_window[-1] > mean + std:
                self.rolling_window.pop()

            self.current_outage = {
                        "start": bucket_ts,
                "end": None,
                "peak_offline": int(count_off),
                "peak_offline_ts": bucket_ts,
                "max_trend": trend,
                "peak_offline_probe_ids": set(problematic_probe_ids),
                "mean": mean,
                "std": std,
                "total_probes": self.total_probes,
                "start_reason": reason,
                "end_reason": "finished"
            }


            # Debug print for WORLD
            # if self.is_world:
            #     print(
            #         f"[{self.root_name}] WORLD OUTAGE DETECTED at {bucket_ts}: {count_off} timeouts (baseline: {mean:.1f}±{std:.1f}), reason:{self.current_outage['start_reason']}, ({self.current_outage['end_reason']})")

        # Update ongoing outage
        if self.in_outage and self.current_outage is not None:
            if count_off > self.current_outage["peak_offline"]:
                self.current_outage["peak_offline"] = int(count_off)
                self.current_outage["peak_offline_ts"] = bucket_ts
                self.current_outage["peak_offline_probe_ids"] = set(problematic_probe_ids)

            self.current_outage["max_trend"] = max(self.current_outage.get("max_trend", 0.0), trend)

            # Exit conditions
            cond_static_exit = count_off < self.exit_th
            cond_baseline_exit = count_off < (self.frozen_mean + EXIT_MULTIPLIER * self.frozen_std)
            cond_trend_exit = trend < TREND_THRESHOLD

            if cond_trend_exit and  (cond_baseline_exit or cond_static_exit ):
                self.current_outage["end"] = bucket_ts
                reason = "None"
                if cond_static_exit:
                    reason = "static"
                elif cond_baseline_exit and cond_trend_exit:
                    reason = "baseline"

                self.current_outage["end_reason"] = reason
                self.outages.append(self._serialize_outage(self.current_outage))

                # if self.is_world:
                #     print(f"[{self.root_name}] WORLD OUTAGE ENDED at {bucket_ts}")
                #     count_countries_from_probe_ids(self.current_outage["peak_offline_probe_ids"])


                self.in_outage = False
                self.baseline_frozen = False
                self.frozen_mean = 0.0
                self.frozen_std = 0.0
                self.current_outage = None
                self.trend_counter = 0

        # Update baseline when not frozen
        if not self.baseline_frozen:
            self.rolling_window.append(count_off)

        self.last_bucket_ts = bucket_ts

        if(self.current_bucket_index % 5000 == 0 and self.current_bucket_index != 0):
            entities_to_plot = ["WORLD", "IR", "PT", "ES", "BY", "US", "PH"]  # "PT", "ES", "BR", "BY",
            if self.key in entities_to_plot:
                # print(self.hijack_counter)
                total_probes = self.total_probes
                plot_offline_stacked(self.offline_counts_history, self.key, total_probes, self.root_name)

    def _serialize_outage(self, o: Dict) -> Dict:
        o_copy = dict(o)
        if isinstance(o_copy.get("peak_offline_probe_ids"), set):
            o_copy["peak_offline_probe_ids"] = list(o_copy["peak_offline_probe_ids"])
        return o_copy

    def finalize(self):
        if self.current_bucket_index is not None:
            bucket_ts = START_TIMESTAMP + self.current_bucket_index * BUCKET_SECONDS
            if self.bucket_total > 0:
                pass  # Could finalize last bucket here if needed

        if self.in_outage and self.current_outage is not None:
            end_ts = self.last_bucket_ts if self.last_bucket_ts is not None else int(
                datetime.now(timezone.utc).timestamp())
            self.current_outage["end"] = end_ts
            self.outages.append(self._serialize_outage(self.current_outage))
            self.in_outage = False
            self.current_outage = None

        # Plot if key is in the check list
        entities_to_plot = ["WORLD", "PT", "ES"]  # "PT", "ES", "BR", "BY",
        if self.key in entities_to_plot:
            # print(self.hijack_counter)
            total_probes = self.total_probes
            plot_offline_stacked(self.offline_counts_history, self.key, total_probes, self.root_name)
            # i = 1
            #print mean and std for country
            print(f'{self.key} has mean {self.mean} and std {self.std}')

        return self.outages


# ---------------------------------------------------------------------
# DetectorStream (SIMPLIFIED: no separate WorldState)
# ---------------------------------------------------------------------
class DetectorStream:
    def __init__(self, country_map: Dict[str, str], asn_map: Dict[str, str], asn_totals: Dict[str, str],
                 detection_params: Dict, root_name: str):
        self.root_name = root_name
        self.country_map = country_map  # Save for WORLD probe IDs

        self.asn_probe_ids = defaultdict(set)
        for prb_id, asn in asn_map.items():
            self.asn_probe_ids[str(asn)].add(int(prb_id))

        self.asn_totals = {str(k): int(v) for k, v in asn_totals.items()}
        self.detection_params = detection_params

        self.country_probe_ids = defaultdict(set)
        for prb_id, country in country_map.items():
            self.country_probe_ids[country].add(int(prb_id))

        self.asn_states: Dict[str, EntityState] = {}
        self.country_states: Dict[str, EntityState] = {}
        self.world_state: Optional[EntityState] = None  # Will be created on first use

        self.timestamp_count_dist: Dict[int, int] = defaultdict(int)

    def _set_country_map(self, country_map: Dict[str, str]):
        self.country_map = country_map
        self.country_probe_ids = defaultdict(set)
        for prb_id, country in country_map.items():
            self.country_probe_ids[country].add(int(prb_id))

        # Update existing states
        for state in self.country_states.values():
            state._update_probe_ids(self.country_probe_ids.get(state.key, set()))

        # Update WORLD state with all probes
        if self.world_state is not None:
            all_probe_ids = set()
            for probe_ids in self.country_probe_ids.values():
                all_probe_ids.update(probe_ids)
            self.world_state._update_probe_ids(all_probe_ids)

    def _set_asn_map(self, asn_map: Dict[str, str]):
        self.asn_probe_ids = defaultdict(set)
        for prb_id, asn in asn_map.items():
            self.asn_probe_ids[asn].add(int(prb_id))
        for state in self.asn_states.values():
            state._update_probe_ids(self.asn_probe_ids.get(state.key, set()))

    def _get_or_create_asn_state(self, asn: str) -> EntityState:
        key = str(asn)
        if key not in self.asn_states:
            asn_probes = self.asn_probe_ids.get(key, set())
            params = self.detection_params["asn"]
            self.asn_states[key] = EntityState(
                threshold_fraction=params["threshold_fraction"],
                min_offline=params["min_offline"],
                key=key,
                probe_ids=asn_probes,
                root_name=self.root_name
            )
        return self.asn_states[key]

    def _get_or_create_country_state(self, cc: str) -> EntityState:
        key = str(cc)
        if key not in self.country_states:
            country_probes = self.country_probe_ids.get(key, set())
            params = self.detection_params["country"]
            self.country_states[key] = EntityState(
                threshold_fraction=params["threshold_fraction"],
                min_offline=params["min_offline"],
                key=key,
                probe_ids=country_probes,
                root_name=self.root_name
            )
        return self.country_states[key]

    def _get_or_create_world_state(self) -> EntityState:
        if self.world_state is None:
            # Get all probe IDs from country_map
            all_probe_ids = set()
            for probe_ids in self.country_probe_ids.values():
                all_probe_ids.update(probe_ids)

            # World uses different detection params (we don't really use threshold_fraction for world, but pass it anyway)
            self.world_state = EntityState(
                threshold_fraction=WORLD_THRESHOLD_FRACTION,
                min_offline=50,  # Minimum absolute threshold
                key="WORLD",
                probe_ids=all_probe_ids,
                root_name=self.root_name
            )
        return self.world_state

    def feed_event(self, ev: Dict):
        cc = str(ev.get("country", "unknown"))
        asn = str(ev.get("asn", "unknown"))

        # Feed to WORLD state
        world_state = self._get_or_create_world_state()
        world_state.feed(ev)

        # Country stream
        total_probes_country = len(self.country_probe_ids.get(cc, []))
        if total_probes_country > 6:
            country_state = self._get_or_create_country_state(cc)
            country_state.feed(ev)

        # ASN stream
        # ENABLE ASN
        # total_asn_probes = len(self.asn_probe_ids.get(asn, []))
        # if total_asn_probes > 6:
        #     asn_state = self._get_or_create_asn_state(asn)
        #     asn_state.feed(ev)

    def finalize(self):
        final = {"asn": {}, "country": {}, "world": {}}

        for asn, state in self.asn_states.items():
            final["asn"][asn] = state.finalize()

        for cc, state in self.country_states.items():
            final["country"][cc] = state.finalize()

        # Finalize WORLD
        if self.world_state is not None:
            final["world"]["WORLD"] = self.world_state.finalize()

        return final


def analyze_root(root_name, msm_id, report_path, destination_report_path):
    print(f"Starting root analysis: {root_name} (msm_id={msm_id})")

    country_map = map_at_timestamp_from_all_raw(START_TIMESTAMP, "country_code")
    print(f'Total probes in country map: {len(country_map)}')
    asn_map = map_at_timestamp_from_all_raw(START_TIMESTAMP, "asn_v4")
    detector = DetectorStream(
        country_map=country_map,
        asn_map=asn_map,
        asn_totals=asn_totals,
        detection_params=DETECTION_PARAMS,
        root_name=root_name
    )

    start = START_TIMESTAMP
    while start < END_TIMESTAMP:
        end = min(start + BATCH_SECONDS, END_TIMESTAMP)
        print(f"Fetching results for {root_name} from {start} to {end}…")
        filename = f'{root_name}_dns_{start}_{end}.json.gz'
        file_path = os.path.join(DATA_DIR, filename)

        if os.path.exists(file_path):
            try:
                results = load_results_from_gzip(file_path)
                enrich_with_probe_info(results, probe_info_map)
            except (gzip.BadGzipFile, EOFError, OSError) as e:
                print(f"Corrupted cache file: {file_path}")
                print(f"Error: {e}")
                print("Deleting and re-fetching...")
                os.remove(file_path)
                results = fetch_measurement_results(msm_id, start, end)
                enrich_with_probe_info(results, probe_info_map)
                save_results_as_gzip(results, file_path)
        else:
            results = fetch_measurement_results(msm_id, start, end)
            enrich_with_probe_info(results, probe_info_map)
            save_results_as_gzip(results, file_path)

        for ev in sorted(results, key=lambda e: e["timestamp"]):
            detector.feed_event(ev)

        detector._set_country_map(map_at_timestamp_from_all_raw(end, "country_code"))
        detector._set_asn_map(map_at_timestamp_from_all_raw(end, "asn_v4"))
        start = end

    summary = detector.finalize()

    # Write client-side outages
    with open(report_path, "a", encoding="utf-8") as f:
        f.write(f"\n{'=' * 70}\n")
        f.write(f"===== {root_name} =====\n")
        f.write(f"{'=' * 70}\n\n")
    write_country_outage_report({"country": summary["country"], "asn": summary["asn"]}, report_path)

    # Write destination-side outages
    with open(destination_report_path, "a", encoding="utf-8") as f:
        f.write(f"\n{'=' * 70}\n")
        f.write(f"===== {root_name} =====\n")
        f.write(f"{'=' * 70}\n\n")

        world_outages = summary["world"].get("WORLD", [])
        if world_outages:
            for i, outage in enumerate(world_outages, 1):
                start_dt = datetime.fromtimestamp(outage["start"], tz=timezone.utc)
                end_dt = datetime.fromtimestamp(outage["end"], tz=timezone.utc)
                duration = (outage["end"] - outage["start"]) // 60
                f.write(f"Destination Outage #{i}:\n")
                f.write(f"  Start:          {start_dt.strftime('%Y-%m-%d %H:%M:%S UTC')}\n")
                f.write(f"  End:            {end_dt.strftime('%Y-%m-%d %H:%M:%S UTC')}\n")
                f.write(f"  Duration:       {duration} minutes\n")
                f.write(f"  Peak Timeouts:  {outage['peak_offline']}\n")
                f.write(
                    f"  Peak Time:      {datetime.fromtimestamp(outage['peak_offline_ts'], tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}\n")
                f.write(f"  Baseline:       {outage['mean']:.1f} ± {outage['std']:.1f}\n")
                f.write(f"  Max Trend:      {outage['max_trend']:.2f}\n")
                f.write(f"  Start Reason:      {outage['start_reason']}\n")
                f.write(f"  End Reason:      {outage['end_reason']}\n")
                f.write(f"\n")
        else:
            f.write("  No destination-side outages detected.\n\n")

    print(f"Finished root analysis: {root_name}")
    return root_name

def main_parallel():
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    report_path = os.path.join(OUTPUT_DIR, "outages_report_dns_roots_stream.txt")
    destination_report_path = os.path.join(OUTPUT_DIR, "destination_outages_report.txt")
    # fetch_and_save_all_probes_raw(
    #     os.path.join(_DATA_DIR, "all_raw.json")
    # )

    open(report_path, "w").close()
    open(destination_report_path, "w").close()

    with concurrent.futures.ProcessPoolExecutor() as executor:
        futures = [
            executor.submit(analyze_root, root_name, msm_id, report_path, destination_report_path)
            for root_name, msm_id in ROOT_SERVER_MEASUREMENTS.items()
        ]
        for f in concurrent.futures.as_completed(futures):
            print(f"Completed {f.result()}")

    print(f"Wrote client-side outage report to {report_path}")
    print(f"Wrote destination-side outage report to {destination_report_path}")


if __name__ == "__main__":
    # profiler = cProfile.Profile()
    # profiler.enable()

    start_time = time.time()
    main_parallel()
    elapsed = time.time() - start_time
    print(f"Main finished in {elapsed:.2f} seconds")

    # profiler.disable()
    # stats = pstats.Stats(profiler)
    # stats.sort_stats('cumulative')
    # stats.print_stats(20)  # Top 20 slowest functions
