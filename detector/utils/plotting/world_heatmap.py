import os
import re
import requests
import zipfile
import io
import geopandas as gpd
import matplotlib.pyplot as plt
import pycountry
from collections import Counter
import numpy as np

# --------------------------------------
# Hardcoded paths
# --------------------------------------
INPUT_PATH = r"D:\Uni\Master-Thesis\atlas-outage-detection\detector\output\ConnectDisconnect\LongTermAnalysis\outages_report_filtered_4mins.txt"
OUTPUT_PATH = os.path.join(os.path.dirname(INPUT_PATH), "outage_bubble_map.png")

# Natural Earth URL (your preferred CDN)
NE_URL = "https://naciscdn.org/naturalearth/110m/cultural/ne_110m_admin_0_countries.zip"

# --------------------------------------
# Download + load world shapefile
# --------------------------------------
def load_world():
    script_dir = os.path.dirname(os.path.abspath(__file__))
    ne_dir = os.path.join(script_dir, "naturalearth_lowres")
    shp_path = os.path.join(ne_dir, "ne_110m_admin_0_countries.shp")

    if not os.path.exists(shp_path):
        print("Downloading Natural Earth shapefile…")
        os.makedirs(ne_dir, exist_ok=True)
        r = requests.get(NE_URL)
        r.raise_for_status()

        z = zipfile.ZipFile(io.BytesIO(r.content))
        z.extractall(ne_dir)
        print("Natural Earth data downloaded.")

    world = gpd.read_file(shp_path)
    world = world.rename(columns={"ISO_A3": "iso_a3", "NAME": "name"})
    return world

# --------------------------------------
# Parse outages
# --------------------------------------
OUTAGE_RE = re.compile(
    r"\bCountry\s+([A-Z]{2})\s+had an outage from",
    flags=re.IGNORECASE,
)

def alpha2_to_iso3(alpha2):
    try:
        c = pycountry.countries.get(alpha_2=alpha2)
        return c.alpha_3 if c else None
    except:
        return None

def count_outages(path):
    with open(path, "r", encoding="utf-8", errors="ignore") as f:
        text = f.read()

    # Find ALL occurrences of "Country XX had an outage"
    matches = OUTAGE_RE.findall(text)
    alpha2_list = [m.upper() for m in matches]

    iso3_list = []
    for code in alpha2_list:
        iso3 = alpha2_to_iso3(code)
        if iso3:
            iso3_list.append(iso3)

    return Counter(iso3_list)

# --------------------------------------
# Plot bubble map
# --------------------------------------
def make_bubble_map():
    world = load_world()
    outage_counts = count_outages(INPUT_PATH)
    outage_counts = {k: np.log1p(v) for k, v in outage_counts.items()}

    print(f"Loaded {len(outage_counts)} countries with outages.")

    world["outages"] = world["iso_a3"].map(outage_counts).fillna(0)

    # Compute centroids
    world["centroid"] = world.geometry.centroid

    fig, ax = plt.subplots(1, 1, figsize=(14, 8))
    ax.set_facecolor("white")

    # Draw base map
    world.plot(ax=ax, color="white", edgecolor="black", linewidth=0.4)

    # Bubble scaling
    max_out = world["outages"].max()
    scale = 100  # adjust bubble size scale

    xs = world["centroid"].x
    ys = world["centroid"].y
    sizes = world["outages"] * scale

    ax.scatter(xs, ys, s=sizes.clip(upper=600), color="red", alpha=(0.004 * sizes).clip(upper=1.0), linewidth=0)
    ax.set_title("Outage Bubble Map (Bubble Size = # Outages)", fontsize=18)
    ax.axis("off")

    plt.tight_layout()
    plt.savefig(OUTPUT_PATH, dpi=200, bbox_inches="tight")
    plt.close()
    print(f"Saved: {OUTPUT_PATH}")


if __name__ == "__main__":
    make_bubble_map()