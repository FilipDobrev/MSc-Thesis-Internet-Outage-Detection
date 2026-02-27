import re
import os
import time
from collections import defaultdict
from detector.utils.utils import fetch_measurement_results
from concurrent.futures import ThreadPoolExecutor, as_completed

_THIS_DIR = os.path.dirname(os.path.abspath(__file__))
_PROJECT_ROOT = os.path.normpath(os.path.join(_THIS_DIR, os.pardir, os.pardir))
_OUTPUT_DIR = os.path.join(_PROJECT_ROOT, "detector", "output", "ConnectDisconnect", "LongTermAnalysis")

ROOT_SERVER_MEASUREMENTS = {
    "A-root": 10309,
    "B-root": 10310,
    "C-root": 10311,
    "D-root": 10312,
    "E-root": 10313,
#     "F-root": 10304,
#     "G-root": 10314,
#     "H-root": 10315,
#     "I-root": 10305,
#     "J-root": 10316,
#     "K-root": 10301,
#     "L-root": 10308,
#     "M-root": 10306,
}

INPUT_PATH = os.path.join(_OUTPUT_DIR, "outages_report_filtered_4mins.txt")
OUTPUT_PATH = os.path.join(_OUTPUT_DIR, "outages_report_filtered_4mins_validated.txt")
WINDOW = 400  # seconds before/after timestamp

def classify_result(rec):
    if "result" in rec and isinstance(rec["result"], dict):
        return "success"
    return "error"

def validate_outage(timestamp: int, probe_ids: list[int]):
    start = timestamp - WINDOW
    stop = timestamp + WINDOW
    probe_status = defaultdict(list)

    def fetch_and_process(root_name, msm_id):
        print(f"Fetching {root_name} ({msm_id})...")
        results = fetch_measurement_results(msm_id, start_time=start, end_time=stop)
        prb_id_count = sum(1 for r in results if "prb_id" in r)
        print(f"Total prb_id entries in results: {prb_id_count}")
        for r in results:
            pid = r.get("prb_id")
            if pid in probe_ids:
                status = classify_result(r)
                probe_status[pid].append(status)

    timer_start = time.time()
    # Parallel fetch
    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = [
            executor.submit(fetch_and_process, root_name, msm_id)
            for root_name, msm_id in ROOT_SERVER_MEASUREMENTS.items()
        ]
        for future in as_completed(futures):
            future.result()  # propagate exceptions if any
    elapsed = time.time() - timer_start
    print(f"Total runtime for measurements: {elapsed:.2f} seconds")
    # Categorize probes
    categories = {"online": [], "partial": [], "offline": []}
    for pid in probe_ids:
        statuses = probe_status.get(pid, [])
        if not statuses:
            categories["offline"].append(pid)
            print("No statuses: " + str(pid))
        else:
            error_count = sum(1 for s in statuses if s == "error")
            if error_count == len(statuses):
                categories["offline"].append(pid)
            elif error_count > 0:
                categories["partial"].append(pid)
            else:
                categories["online"].append(pid)

    total = len(probe_ids)
    degraded = len(categories["partial"]) + len(categories["offline"])
    outage_confirmed = degraded > total / 2

    print("\nValidation Summary:")
    print(f" Online:  {categories['online']}")
    print(f" Partial: {categories['partial']}")
    print(f" Offline: {categories['offline']}")
    print(f"\nOutage confirmed: {'YES' if outage_confirmed else 'NO'}")

    return categories, outage_confirmed


def parse_peak_ts_and_probes(line: str):
    ts_match = re.search(r"Peak TS: (\d+)", line)
    probes_match = re.search(r"ProbeIDs: \[(.*?)\]", line)
    if not ts_match or not probes_match:
        return None
    peak_ts = int(ts_match.group(1))
    probe_ids = [int(p.strip()) for p in probes_match.group(1).split(",") if p.strip().isdigit()]
    return peak_ts, probe_ids

def main():
    with open(INPUT_PATH, "r", encoding="utf-8") as f:
        lines = f.readlines()

    output_lines = []
    for line in lines:
        if line.strip().startswith("Country"):
            parsed = parse_peak_ts_and_probes(line)
            if not parsed:
                output_lines.append("FALSE POSITIVE " + line)
                continue
            peak_ts, probe_ids = parsed
            _, confirmed = validate_outage(peak_ts, probe_ids)
            tag = "CONFIRMED" if confirmed else "FALSE POSITIVE"
            output_lines.append(f"{tag} {line}")
        else:
            output_lines.append(line)

    with open(OUTPUT_PATH, "w", encoding="utf-8") as f:
        f.writelines(output_lines)

    print(f"Validation complete. Tagged report saved to:\n{OUTPUT_PATH}")

if __name__ == "__main__":
    start = time.time()
    main()
    elapsed = time.time() - start
    print(f"Total runtime: {elapsed:.2f} seconds")

    # start = time.time()
    # peak_ts = 1747538226
    # probe_ids = [1007969,60419,62740,60315,62906,64267,61341]
    #
    # validate_outage(peak_ts, probe_ids)
    #
    # elapsed = time.time() - start
    # print(f"Total runtime: {elapsed:.2f} seconds")
