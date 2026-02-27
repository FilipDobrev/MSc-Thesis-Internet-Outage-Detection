import json
from collections import defaultdict

# Input and output paths
input_path = r"D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\20251125.json"
output_path = r"D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\probe_country_map_new.json"

def build_probe_country_map(input_file, output_file):
    with open(input_file, 'r', encoding='utf-8') as f:
        data = json.load(f)

    probes = data.get("objects", [])
    probe_country_map = {
        str(probe["id"]): probe.get("country_code", "XX")
        for probe in probes if "id" in probe
    }

    with open(output_file, 'w', encoding='utf-8') as out:
        json.dump(probe_country_map, out, indent=2)

    print(f"Saved JSON map to {output_file}")


def count_probes_per_asn(input_file, output_file):
    with open(input_file, 'r', encoding='utf-8') as f:
        data = json.load(f)

    probes = data.get("objects", [])
    asn_counts = defaultdict(int)

    for probe in probes:
        asn = probe.get("asn_v4") or probe.get("asn_v6")
        if asn:
            asn_counts[str(asn)] += 1

    with open(output_file, 'w', encoding='utf-8') as out:
        json.dump(asn_counts, out, indent=2)

    print(f"Saved ASN probe counts to {output_file}")



if __name__ == "__main__":
    build_probe_country_map(input_path, output_path)
    #count_probes_per_asn(input_path, r"D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\probe_asn_totals.json")