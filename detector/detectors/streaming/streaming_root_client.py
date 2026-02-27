import concurrent.futures
import random
import time
from datetime import datetime, timezone
import os
import math
from collections import defaultdict, deque
from typing import Optional, Callable, List, Dict, Set
import re
import websocket, json

from detector.utils.graph_utils import plot_offline_timeline, plot_offline_stacked
from detector.utils.reporting_utils import write_country_outage_report, append_outages_to_file
from detector.utils.utils import (
    fetch_measurement_results,
    load_results_from_gzip,
    save_results_as_gzip,
    enrich_with_probe_info,
    load_probe_country_map,
    load_probe_locations,
    read_outages, map_at_timestamp_from_all_raw,
)

# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------
PROBE_COUNTRY_ASN_MAP_PATH = r"D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\asn_v4_country_total.json"
PROBE_COUNTRY_MAP_PATH = r"D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\probe_country_map.json"

REPORT_FILE = r"/detector/output/outages_report_dns_roots_stream.txt"

probe_info_map = load_probe_country_map(PROBE_COUNTRY_ASN_MAP_PATH)
country_map =load_probe_country_map(PROBE_COUNTRY_MAP_PATH)
asn_totals = load_probe_country_map(r'D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\probe_asn_totals.json')
probe_locations = load_probe_locations(r'D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\20250914.json')

DATA_DIR = r'D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\roots'
OUTPUT_DIR = r'D:\Uni\Master-Thesis\atlas-outage-detection\detector\output\DNSRoots\StreamAnalysis'

ROOT_RDATA_REGEX = {
    "A-root": r"^nnn1-[a-z0-9]+(?:-[a-z0-9]+)*$",      # e.g. nnn1-defra-4, nnn1-lon8, nnn1-ams5
    "B-root": r"^b[0-9]+-[a-z0-9]+$",               # e.g. b1-scl, b2-ams, b3-lax
    "K-root": r"^ns[0-9]\.[a-z]{2}-[a-z]{3}\.k\.ripe\.net$",
    # e.g. ns1.nl-ams.k.ripe.net, ns2.us-mia.k.ripe.net, ns3.ro-buh.k.ripe.net
}


ROOT_SERVER_MEASUREMENTS = {
    "A-root": 10309,
    "B-root": 10310,
    # "C-root": 10311,
    # "D-root": 10312,
    # "E-root": 10313,
    # "F-root": 10304,
    "G-root": 10314,
    # "H-root": 10315,
    # "I-root": 10305,
    # "J-root": 10316,
    "K-root": 10301,
    # "L-root": 10308,
    # "M-root": 10306,
}
START_TIMESTAMP = 1745700822 #1745700822 IBR 1448861433
END_TIMESTAMP = 1746640822 #	1746000822 IBR 1747700822   1448971433
BATCH_SECONDS = 10000#1529800
BUCKET_SECONDS = 240  # 4-minute buckets; index 0: [START, START+240), index 1: [START+240, START+480), ...

DETECTION_PARAMS = {
    "asn": {"threshold_fraction": 1, "min_offline": 7},
    "country": {"threshold_fraction": 1, "min_offline": 7},
}

ROLLING_WINDOW_SIZE = 300
ALPHA_SHORT = 0.3
ALPHA_LONG = 0.05
ONSET_MULTIPLIER = 3
EXIT_MULTIPLIER = 1
TREND_THRESHOLD = 6.5
TREND_WINDOW = 5

# ---------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------

def is_valid_rdata(root_name, rdata):
    pattern = ROOT_RDATA_REGEX.get(root_name)
    if not pattern:
        return True  # if no regex defined → assume valid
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
# EntityState (per-country or per-ASN), bucketed inside feed()
# ---------------------------------------------------------------------
class EntityState:
    def __init__(self, threshold_fraction: float, min_offline: int, key: str, probe_ids: set, root_name: str,):
        self.root_name = root_name
        self.key = key #They key is either the current country or ASN
        self.total_probes = len(probe_ids)
        self.threshold_fraction = threshold_fraction
        self.min_offline = min_offline
        self.probe_ids = probe_ids

        self.static_th = max(self.min_offline, math.ceil(self.total_probes * self.threshold_fraction))
        self.exit_th = max(math.ceil(self.total_probes * 0.2), math.ceil(self.static_th / 2))

        # Rolling stats
        self.rolling_window: deque = deque(maxlen=ROLLING_WINDOW_SIZE)
        self.ewma_short: Optional[float] = None
        self.ewma_long: Optional[float] = None
        self.trend_counter: int = 0

        # Outage handling
        self.in_outage: bool = False
        self.baseline_frozen: bool = False
        self.frozen_mean: float = 0.0
        self.frozen_std: float = 0.0

        self.current_outage: Optional[Dict] = None
        self.outages: List[Dict] = []
        self.last_bucket_ts: Optional[int] = None

        # Per-bucket accumulators (for this entity)
        self.current_bucket_index: Optional[int] = None
        self.bucket_total: int = 0
        self.bucket_success: int = 0
        self.bucket_online_ids: Set[int] = set()
        self.hijacked_probe_ids: Set[int] = set()
        self.missing_rdata_probe_ids: Set[int] = set()
        ## add for timeout socket and senderror
        self.timedout_probe_ids: Set[int] = set()
        self.socketerror_probe_ids: Set[int] = set()
        self.senderror_probe_ids: Set[int] = set()
        # History tracking per timestamp (for plotting/reporting)
        self.offline_counts_history: List[Dict] = []
        self.i=0
        self.hijack_counter: Dict[str, int] = defaultdict(int)

    def _update_probe_ids(self, probe_ids: set):
        self.probe_ids = probe_ids
        self.total_probes = len(probe_ids)
        self.static_th = max(self.min_offline, math.ceil(self.total_probes * self.threshold_fraction))
        self.exit_th = max(math.ceil(self.total_probes * 0.2), math.ceil(self.static_th / 2))

    def feed(self, ev: Dict):
        """Main entry: classify event + handle bucket rollover."""
        ts = int(ev["timestamp"])
        bucket_index = self._compute_bucket_index(ts)

        if self.current_bucket_index is None:
            self.current_bucket_index = bucket_index

        if bucket_index > self.current_bucket_index:
            self._rollover_bucket()
            self.current_bucket_index = bucket_index

        self.bucket_total += 1
        prb_id = int(ev.get("prb_id", -1))

        # ---- 1) Errors ----
        if "error" in ev:
            self._record_error(ev["error"], prb_id)
            return

        # ---- 2) DNS Success (valid RDATA or hijack) ----
        # If no answers → this is not a success → treat as hijack
        ans = ev.get("result", {}).get("answers", [])
        rdata = ans[0]["RDATA"][0] if ans and ans[0].get("RDATA") else None
        if rdata is None:
            self.missing_rdata_probe_ids.add(prb_id)
            return
        elif not is_valid_rdata(self.root_name, rdata):
            self.hijack_counter[rdata] += 1
            self.hijacked_probe_ids.add(prb_id)
            # if rdata is not None and self.key == "BY":
            #     print(f"Detected hijack for entity {self.key} at timestamp {ts}, probe {prb_id}, rdata={rdata}")
            return


        # ---- 3) Valid success ----
        self._record_success(prb_id)

    # -------------------------
    #      Helper methods
    # -------------------------

    def _compute_bucket_index(self, ts: int) -> int:
        idx = (ts - START_TIMESTAMP) // BUCKET_SECONDS
        return max(idx, 0)

    def _rollover_bucket(self):
        """Finalize previous bucket and reset accumulators."""
        bucket_ts = START_TIMESTAMP + self.current_bucket_index * BUCKET_SECONDS
        self._finalize_bucket(bucket_ts)

        self.bucket_total = 0
        self.bucket_success = 0
        self.bucket_online_ids.clear()

        # Reset per-bucket flags
        self.hijacked_probe_ids.clear()
        self.missing_rdata_probe_ids.clear()
        self.timedout_probe_ids.clear()
        self.socketerror_probe_ids.clear()
        self.senderror_probe_ids.clear()

    # -------------------------
    #      Error handling
    # -------------------------

    def _record_error(self, err: Dict, prb_id: int):
        """Classify timeout/socket/senderror into the right set."""
        err_type = list(err.keys())[0]
        if err_type == "timeout":
            self.timedout_probe_ids.add(prb_id)
        elif err_type == "socket":
            self.socketerror_probe_ids.add(prb_id)
        elif err_type == "senderror":
            self.senderror_probe_ids.add(prb_id)

    # -------------------------
    #      Success handling
    # -------------------------

    def _record_success(self, prb_id: int):
        self.bucket_success += 1
        self.bucket_online_ids.add(prb_id)

    def _finalize_bucket(self, bucket_ts: int):
        """
        Compute offline count for the bucket and update detection state.
        """
        total = self.bucket_total
        offline_probe_ids = self.probe_ids - self.bucket_online_ids
        extra_online_probe_ids = self.bucket_online_ids - self.probe_ids # For Debug purposes
        count_off =  len(offline_probe_ids)#self.total_probes - self.bucket_success

        # if(self.key == "UZ"):
        #    print(f"offline={count_off}, total_probes={self.total_probes}, online_probes={len(self.bucket_online_ids)}, extra={len(extra_online_probe_ids)}, extra_probes={extra_online_probe_ids}, responsive={self.bucket_online_ids}")

        #if rolling window less than 10% directly fill and skio
        if(len(self.rolling_window) < ROLLING_WINDOW_SIZE / 10):
            self.rolling_window.append(float(count_off))
            return

        offline_hijacked = len(self.hijacked_probe_ids)
        offline_timedout = len(self.timedout_probe_ids)
        offline_socketerror = len(self.socketerror_probe_ids)
        offline_senderror = len(self.senderror_probe_ids)
        offline_missing_rdata = len(self.missing_rdata_probe_ids)
        offline_nonresponsive = len(self.probe_ids - self.bucket_online_ids - self.hijacked_probe_ids - self.timedout_probe_ids - self.socketerror_probe_ids - self.senderror_probe_ids - self.missing_rdata_probe_ids)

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
        # Record history for plotting/reporting
        self.offline_counts_history.append(
            {"timestamp": bucket_ts, "offline_count": offline_hijacked, "mean": mean, "std": std, "type":"hijack"})
        self.offline_counts_history.append(
            {"timestamp": bucket_ts, "offline_count": offline_socketerror, "mean": mean, "std": std, "type": "socketerror"})
        self.offline_counts_history.append(
            {"timestamp": bucket_ts, "offline_count": offline_senderror, "mean": mean, "std": std, "type": "senderror"})
        self.offline_counts_history.append(
            {"timestamp": bucket_ts, "offline_count": offline_timedout, "mean": mean, "std": std, "type": "timedout"})
        self.offline_counts_history.append(
            {"timestamp": bucket_ts, "offline_count": offline_nonresponsive, "mean": mean, "std": std, "type": "nonresponsive"})
        self.offline_counts_history.append(
            {"timestamp": bucket_ts, "offline_count": offline_missing_rdata, "mean": mean, "std": std, "type": "missing_rdata"})
        self.offline_counts_history.append(
            {"timestamp": bucket_ts, "offline_count": count_off, "mean": mean, "std": std, "type": "total"})

        self.last_bucket_ts = bucket_ts

        # Trend counter
        if trend > TREND_THRESHOLD:
            self.trend_counter += 1
        else:
            self.trend_counter = 0

        # Onset detection
        max_prev = max(self.rolling_window) if len(self.rolling_window) > 0 else 0.0
        cond_static = count_off >= self.static_th
        cond_baseline = (count_off > max_prev + ONSET_MULTIPLIER * std)
        cond_creep = (self.trend_counter >= TREND_WINDOW)

        if (not self.in_outage) and (cond_static or cond_baseline or cond_creep):
            self.in_outage = True
            self.baseline_frozen = True
            self.frozen_mean = mean
            self.frozen_std = std

            # Avoid learning outage: trim recent spikes
            while len(self.rolling_window) > 0 and self.rolling_window[-1] > mean + std:
                self.rolling_window.pop()

            self.current_outage = {
                "start": bucket_ts,
                "end": None,
                "peak_offline": int(count_off),
                "peak_offline_ts": bucket_ts,
                "max_trend": trend,
                "peak_offline_probe_ids": set(offline_probe_ids),
                "mean": mean,
                "std": std,
                "total_probes": self.total_probes,
            }

        # Update ongoing outage state
        if self.in_outage and self.current_outage is not None:
            if count_off > self.current_outage["peak_offline"]:
                self.current_outage["peak_offline"] = int(count_off)
                self.current_outage["peak_offline_ts"] = bucket_ts
                self.current_outage["peak_offline_probe_ids"] = set(offline_probe_ids)

            self.current_outage["max_trend"] = max(self.current_outage.get("max_trend", 0.0), trend)

            # Exit conditions
            cond_static_exit = count_off < self.exit_th
            cond_baseline_exit = count_off < (self.frozen_mean + EXIT_MULTIPLIER * self.frozen_std)
            cond_trend_exit = trend < TREND_THRESHOLD

            if cond_static_exit or (cond_baseline_exit and cond_trend_exit):
                self.current_outage["end"] = bucket_ts
                self.outages.append(self._serialize_outage(self.current_outage))
                self.in_outage = False
                self.baseline_frozen = False
                self.frozen_mean = 0.0
                self.frozen_std = 0.0
                self.current_outage = None
                self.trend_counter = 0

        # Update baseline window when not frozen
        if not self.baseline_frozen:
            self.rolling_window.append(count_off)

    def _serialize_outage(self, o: Dict) -> Dict:
        o_copy = dict(o)
        if isinstance(o_copy.get("peak_offline_probe_ids"), set):
            o_copy["peak_offline_probe_ids"] = list(o_copy["peak_offline_probe_ids"])
        return o_copy

    def finalize(self):
        """
        Finalize the currently open bucket and close any in-progress outage.
        """
        if self.current_bucket_index is not None:
            bucket_ts = START_TIMESTAMP + self.current_bucket_index * BUCKET_SECONDS
            # Only finalize if we actually accumulated events in this bucket
            if self.bucket_total > 0:
                a = 1 #self._finalize_bucket(bucket_ts)

        # Close ongoing outage to last known bucket timestamp
        if self.in_outage and self.current_outage is not None:
            end_ts = self.last_bucket_ts if self.last_bucket_ts is not None else int(datetime.now(timezone.utc).timestamp())
            self.current_outage["end"] = end_ts
            self.outages.append(self._serialize_outage(self.current_outage))
            self.in_outage = False
            self.current_outage = None

        # Optional plotting
        countries_to_check = ["PT", "ES", "BR", "BY"]
        if (self.key in countries_to_check):
            total_probes = self.total_probes
            # plot_offline_timeline(self.offline_counts_history, self.key, total_probes, self.root_name)
            plot_offline_stacked(self.offline_counts_history, self.key, total_probes, self.root_name)
            #print hijacked counter
            # print(f"Hijack counter for entity {self.key} at root {self.root_name}: {self.hijack_counter}")
        return self.outages

# ---------------------------------------------------------------------
# DetectorStream: orchestrates ASN + country processing, event-by-event
# ---------------------------------------------------------------------
class DetectorStream:
    def __init__(self, country_map: Dict[str, str], asn_map: Dict[str, str], asn_totals: Dict[str, str], detection_params: Dict, root_name: str):
        self.root_name = root_name

        self.asn_probe_ids = defaultdict(set)
        for prb_id, asn in asn_map.items():
            self.asn_probe_ids[str(asn)].add(int(prb_id))

        self.asn_totals = {str(k): int(v) for k, v in asn_totals.items()}
        self.detection_params = detection_params

        # Country -> set(probe_ids)
        self.country_probe_ids = defaultdict(set)
        for prb_id, country in country_map.items():
            self.country_probe_ids[country].add(int(prb_id))

        # States
        self.asn_states: Dict[str, EntityState] = {}
        self.country_states: Dict[str, EntityState] = {}

        # Per-bucket event-count distribution (events -> #timestamps)
        self.timestamp_count_dist: Dict[int, int] = defaultdict(int)

    def _set_country_map(self, country_map: Dict[str, str]):
        self.country_probe_ids = defaultdict(set)
        for prb_id, country in country_map.items():
            self.country_probe_ids[country].add(int(prb_id))
        for state in self.country_states.values():
            state._update_probe_ids(self.country_probe_ids.get(state.key, set()))

    def _set_asn_map(self, asn_map: Dict[str, str]):
        self.asn_probe_ids = defaultdict(set)
        for prb_id, asn in asn_map.items():
            self.asn_probe_ids[asn].add(int(prb_id))
        for state in self.asn_states.values():
            state._update_probe_ids(self.asn_probe_ids.get(state.key, set()))


    def _register_timestamp_count(self, country_code: str, ev_count: int):
        self.timestamp_count_dist[int(ev_count)] += 1

    def _get_or_create_asn_state(self, asn: str) -> EntityState:
        key = str(asn)
        if key not in self.asn_states:
            asn_probes = self.asn_probe_ids.get(key, set())
            #print type of asn probes
            params = self.detection_params["asn"]
            self.asn_states[key] = EntityState(
                threshold_fraction=params["threshold_fraction"],
                min_offline=params["min_offline"],
                key=key,
                #reporter=None,#self._register_timestamp_count
                probe_ids = asn_probes,
                root_name=self.root_name
            )
        return self.asn_states[key]

    def _get_or_create_country_state(self, cc: str) -> EntityState:
        key = str(cc)
        if key not in self.country_states:
            country_probes = self.country_probe_ids.get(key, [])
            params = self.detection_params["country"]
            self.country_states[key] = EntityState(
                threshold_fraction=params["threshold_fraction"],
                min_offline=params["min_offline"],
                key=key,
                #reporter=None,#self._register_timestamp_count
                probe_ids = country_probes,
                root_name=self.root_name
            )
        return self.country_states[key]

    def feed_event(self, ev: Dict):
        """
        Stream one enriched event into country and ASN states.
        """
        cc = str(ev.get("country", "unknown"))
        asn = str(ev.get("asn", "unknown"))


        # Country stream (skip tiny populations based on static probe map)
        total_probes_country = len(self.country_probe_ids.get(cc, []))
        if total_probes_country > 6:
            country_state = self._get_or_create_country_state(cc)
            # if(cc == "UZ" and ev['timestamp'] < 1745901062):
            #     print(f"Feeding event for country {cc} at timestamp {ev['timestamp']}")
            country_state.feed(ev)

        # ASN stream (optional; kept similar to original)
        asn_state = self._get_or_create_asn_state(asn)
        asn_state.feed(ev)

    def finalize(self):
        final = {"asn": {}, "country": {}}
        for asn, state in self.asn_states.items():
            final["asn"][asn] = state.finalize()
        for cc, state in self.country_states.items():
            final["country"][cc] = state.finalize()

        return final

# ---------------------------------------------------------------------
# Main runner: per-root streaming; enrichment + event-by-event feed
# ---------------------------------------------------------------------
# def main():
#     os.makedirs(DATA_DIR, exist_ok=True)
#     os.makedirs(OUTPUT_DIR, exist_ok=True)
#
#     report_path = os.path.join(OUTPUT_DIR, "outages_report_dns_roots_stream.txt")
#     # Clear report file
#     open(report_path, "w").close()
#
#     # Process each root separately and append section to the shared report
#     for root_name, msm_id in ROOT_SERVER_MEASUREMENTS.items():
#         print(f"Starting root analysis: {root_name} (msm_id={msm_id})")
#         analyze_root(root_name, msm_id, report_path)
#
#     print(f"Wrote multi-root outage report to {report_path}")


def analyze_root_stream(root_name, msm_id, report_path):
    country_map = map_at_timestamp_from_all_raw(START_TIMESTAMP, "country_code")
    asn_map = map_at_timestamp_from_all_raw(START_TIMESTAMP, "asn_v4")

    detector = DetectorStream(
        country_map=country_map,
        asn_map=asn_map,
        asn_totals=asn_totals,
        detection_params=DETECTION_PARAMS,
        root_name=root_name
    )

    ws = websocket.WebSocket()
    ws.connect("wss://atlas-stream.ripe.net/stream/?client=root-detector")

    ws.send(json.dumps(["atlas_subscribe", {
        "streamType": "result",
        "msm": msm_id
    }]))

    for raw in ws:
        msg = json.loads(raw)
        if msg[0] != "atlas_result":
            continue

        ev = msg[1]
        enrich_with_probe_info([ev], probe_info_map)

        ans = ev.get("result", {}).get("answers", [])
        rdata = ans[0]["RDATA"][0] if ans and ans[0].get("RDATA") else None
        if rdata is None or not is_valid_rdata(root_name, rdata):
            continue

        detector.feed_event(ev)

    summary = detector.finalize()

    with open(report_path, "a", encoding="utf-8") as f:
        f.write(f"===== {root_name} =====\n")
    write_country_outage_report(
        {"country": summary["country"], "asn": summary["asn"]},
        report_path
    )

    return root_name



def main_parallel_stream():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    report_path = os.path.join(OUTPUT_DIR, "outages_report_streaming.txt")
    open(report_path, "w").close()

    with concurrent.futures.ProcessPoolExecutor() as executor:
        futures = [
            executor.submit(analyze_root_stream, root_name, msm_id, report_path)
            for root_name, msm_id in ROOT_SERVER_MEASUREMENTS.items()
        ]

        for f in concurrent.futures.as_completed(futures):
            print("Completed", f.result())

    print(f"Wrote multi-root outage report to {report_path}")



if __name__ == "__main__":
    start_time = time.time()
    main_parallel_stream()
    elapsed = time.time() - start_time
    print(f"Main finished in {elapsed:.2f} seconds")