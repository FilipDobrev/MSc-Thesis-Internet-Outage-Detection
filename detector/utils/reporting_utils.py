from datetime import UTC
import json
import os
from collections import defaultdict
from datetime import datetime

from detector.utils.utils import load_probe_country_map

_THIS_DIR = os.path.dirname(os.path.abspath(__file__))
_PROJECT_ROOT = os.path.normpath(os.path.join(_THIS_DIR, os.pardir, os.pardir))
_DATA_DIR = os.path.join(_PROJECT_ROOT, "detector", "data")

PROBE_COUNTRY_MAP_PATH = os.path.join(_DATA_DIR, "probe_country_map.json")
ANS_TOTALS_PATH = os.path.join(_DATA_DIR, "probe_asn_totals.json")
REPORT_FILE = os.path.join(_PROJECT_ROOT, "detector", "output", "outages_report_old_code.txt")
country_map = load_probe_country_map(PROBE_COUNTRY_MAP_PATH)
asn_probe_totals = load_probe_country_map(ANS_TOTALS_PATH)


# -----------------------------------------------------------------------------
# Reporting
# -----------------------------------------------------------------------------

# def write_country_outage_report(results, report_path):
#     """Write outages to report, only those lasting >= 1 hour. Overwrites file."""
#     # Build country -> probe IDs map
#     country_probe_ids = defaultdict(set)
#     for prb_id, country in country_map.items():
#         country_probe_ids[country].add(int(prb_id))
#     country_probe_totals = {country: len(probes) for country, probes in country_probe_ids.items()}
#
#     with open(report_path, "a", encoding="utf-8") as f:
#         f.write("=== Country-Level Outages ===\n\n")
#         for country, outages in sorted(results.get("country", {}).items()):
#             # total_probes = country_probe_totals.get(country, 0)
#             filtered = [o for o in outages if o["end"] and o["end"] - o["start"] >= 1]
#             if filtered:
#                 f.write(f"{country}:\n")
#                 for o in filtered:
#                     total_probes = o.get("total_probes") or country_probe_totals.get(country, 0)
#                     s = datetime.fromtimestamp(o["start"], tz=UTC)
#                     e = datetime.fromtimestamp(o["end"], tz=UTC)
#                     d = e - s
#                     peak = o["peak_offline"]
#                     percent = (peak / total_probes * 100) if total_probes else 0
#                     peak_ts = datetime.fromtimestamp(o["peak_offline_ts"], tz=UTC) if "peak_offline_ts" in o else "N/A"
#                     f.write(
#                         f"Country {country} had an outage from {s:%Y-%m-%d %H:%M:%S} UTC to {e:%Y-%m-%d %H:%M:%S} UTC "
#                         f"(Duration: {d}, Peak offline probes: {peak} / {total_probes} ({percent:.1f}%), "
#                         f"Mean: {o['mean']:.2f}, Std: {o['std']:.2f}, Peak at: {peak_ts}, Peak TS: {o["peak_offline_ts"]}, ProbeIDs: [{','.join(map(str, o['peak_offline_probe_ids']))}])\n"
#                     )
#                 f.write("\n")
#         f.write("=== ASN-Level Outages ===\n\n")
#         for asn, outages in sorted(results.get("asn", {}).items(),
#                                    key=lambda x: int(x) if str(x).isdigit() else str(x)):
#             filtered = [o for o in outages if o["end"] and o["end"] - o["start"] >= 1]
#             if filtered:
#                 f.write(f"ASN {asn}:\n")
#                 for o in filtered:
#                     total_probes = o.get("total_probes") or asn_probe_totals.get(asn, 0)
#
#                     s = datetime.fromtimestamp(o["start"], tz=UTC)
#                     e = datetime.fromtimestamp(o["end"], tz=UTC)
#                     d = e - s
#                     peak = o["peak_offline"]
#                     percent = (peak / total_probes * 100) if total_probes else 0
#                     peak_ts = datetime.fromtimestamp(o["peak_offline_ts"], tz=UTC) if "peak_offline_ts" in o else "N/A"
#                     f.write(
#                         f"ASN {asn} had an outage from {s:%Y-%m-%d %H:%M:%S} UTC to {e:%Y-%m-%d %H:%M:%S} UTC "
#                         f"(Duration: {d}, Peak offline probes: {peak} / {total_probes} ({percent:.1f}%), "
#                         f"Mean: {o['mean']:.2f}, Std: {o['std']}, Peak at: {peak_ts}, Peak TS: {o["peak_offline_ts"]}, ProbeIDs: [{','.join(map(str, o['peak_offline_probe_ids']))}])\n"
#                     )
#                 f.write("\n")

def write_country_outage_report(results, report_path):
    """Write outages to report, only those lasting >= 1 hour. Appends to file."""
    # Build country -> probe IDs map
    country_probe_ids = defaultdict(set)
    for prb_id, country in country_map.items():
        country_probe_ids[country].add(int(prb_id))
    country_probe_totals = {country: len(probes) for country, probes in country_probe_ids.items()}

    def format_outage(o, total_probes, label):
        s = datetime.fromtimestamp(o["start"], tz=UTC)
        e = datetime.fromtimestamp(o["end"], tz=UTC)
        d = e - s
        peak = o.get("peak_offline", 0)
        percent = (peak / total_probes * 100) if total_probes else 0
        peak_ts_ts = o.get("peak_offline_ts")
        peak_ts = (datetime.fromtimestamp(peak_ts_ts, tz=UTC).strftime("%Y-%m-%d %H:%M:%S")
                   if peak_ts_ts else "N/A")
        mean = o.get("mean", 0.0)
        std = o.get("std", 0.0)
        probe_ids = o.get("peak_offline_probe_ids", [])
        if isinstance(probe_ids, set):
            probe_ids = list(probe_ids)
        probe_ids_str = ",".join(map(str, probe_ids))
        reasons = []
        if "start_reason" in o and o["start_reason"]:
            reasons.append(f"start={o['start_reason']}")
        if "end_reason" in o and o["end_reason"]:
            reasons.append(f"end={o['end_reason']}")
        reasons_str = f" Reasons: {', '.join(reasons)}" if reasons else ""
        peak_ts_raw = peak_ts_ts if peak_ts_ts is not None else "N/A"

        return (
            f"{label} | {s:%Y-%m-%d %H:%M:%S}–{e:%Y-%m-%d %H:%M:%S} UTC | Dur: {d} | "
            f"Peak: {peak}/{total_probes} ({percent:.1f}%) @ {peak_ts} | Mean: {mean:.2f} Std: {std:.2f} | "
            f"PeakTS: {peak_ts_raw} | Reasons: {reasons_str} |ProbeIDs: [{probe_ids_str}]{reasons_str}\n"
        )

    with open(report_path, "a", encoding="utf-8") as f:
        f.write("=== Country-Level Outages ===\n\n")
        for country, outages in sorted(results.get("country", {}).items()):
            filtered = [o for o in outages if o.get("end") and o["end"] - o["start"] >= 1]
            if filtered:
                f.write(f"{country}:\n")
                for o in filtered:
                    total_probes = o.get("total_probes") or country_probe_totals.get(country, 0)
                    f.write(format_outage(o, total_probes, f"Country {country}"))
                f.write("\n")

        f.write("=== ASN-Level Outages ===\n\n")
        for asn, outages in sorted(results.get("asn", {}).items(),
                                   key=lambda x: int(x) if str(x).isdigit() else str(x)):
            filtered = [o for o in outages if o.get("end") and o["end"] - o["start"] >= 1]
            if filtered:
                f.write(f"ASN {asn}:\n")
                for o in filtered:
                    total_probes = o.get("total_probes") or asn_probe_totals.get(asn, 0)
                    f.write(format_outage(o, total_probes, f"ASN {asn}"))
                f.write("\n")


def append_outages_to_file(outages, file_path, key_type):
    with open(file_path, "a", encoding="utf-8") as f:
        for key, batch_outages in outages.items():
            for o in batch_outages:
                if o["end"] and o["end"] - o["start"] >= 1:
                    # Convert sets to lists for JSON serialization
                    o_serializable = dict(o)
                    if "peak_offline_probe_ids" in o_serializable and isinstance(
                            o_serializable["peak_offline_probe_ids"], set):
                        o_serializable["peak_offline_probe_ids"] = list(o_serializable["peak_offline_probe_ids"])
                    f.write(json.dumps({"key": key, "outage": o_serializable, "type": key_type}) + "\n")
