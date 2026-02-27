import re
import os
from datetime import datetime, timedelta
from collections import defaultdict
import tempfile

import pandas as pd
import geopandas as gpd
import matplotlib.pyplot as plt
import imageio
import pycountry
from PIL import Image

# -----------------------------
# USER-CONFIGURED (no args)
# -----------------------------
INPUT_PATH = r"D:\Uni\Master-Thesis\atlas-outage-detection\detector\output\ConnectDisconnect\LongTermAnalysis\outages_report_filtered_4mins_validated.txt"
OUTPUT_GIF = os.path.join(os.path.dirname(INPUT_PATH), "outages_timeline.gif")
# total GIF length in seconds (adjust if you want a longer/shorter animation)
TOTAL_GIF_SECONDS = 6.0
# figure size in inches
FIGSIZE = (14, 8)
# temporary frames directory (will be cleaned)
TMP_DIR = tempfile.mkdtemp(prefix="outage_frames_")

# -----------------------------
# Parsing the outages file
# -----------------------------
# We'll capture patterns like:
# "AE: FALSE POSITIVE Country AE had an outage from 2025-03-21 14:43:25 UTC to 2025-03-21 14:44:50 UTC (...)"
# or "AF: CONFIRMED Country AF had an outage from 2025-02-27 11:17:48 UTC to 2025-02-27 11:18:26 UTC (...)"
OUTAGE_RE = re.compile(
    r"\b([A-Z]{2})\b\s*:\s*(?:CONFIRMED|FALSE POSITIVE|...)?\s*Country\s+[A-Z]{2}\s+had an outage from\s+"
    r"(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})\s+UTC\s+to\s+(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})\s+UTC",
    flags=re.IGNORECASE,
)

def parse_outages(path):
    with open(path, "r", encoding="utf-8", errors="ignore") as f:
        text = f.read()

    matches = OUTAGE_RE.findall(text)
    # matches: list of tuples (alpha2, start_str, end_str)
    rows = []
    for m in matches:
        alpha2 = m[0].upper()
        start_str = m[1]
        end_str = m[2]
        try:
            start_dt = datetime.strptime(start_str, "%Y-%m-%d %H:%M:%S")
            end_dt = datetime.strptime(end_str, "%Y-%m-%d %H:%M:%S")
        except Exception:
            # fallback if seconds formatting differs
            try:
                start_dt = datetime.fromisoformat(start_str)
                end_dt = datetime.fromisoformat(end_str)
            except Exception:
                continue
        rows.append({"alpha2": alpha2, "start": start_dt, "end": end_dt})
    df = pd.DataFrame(rows)
    return df

# -----------------------------
# Map alpha-2 -> iso_a3 for matching geopandas naturalearth_lowres
# -----------------------------
def alpha2_to_iso3(alpha2):
    try:
        country = pycountry.countries.get(alpha_2=alpha2)
        if country is None:
            return None
        return country.alpha_3
    except Exception:
        return None

# -----------------------------
# Load world geometries
# -----------------------------
def load_world():
    """
    Loads the Natural Earth '110m_admin_0_countries' shapefile manually,
    because GeoPandas 1.0 removed gpd.datasets.get_path.

    The file is downloaded once into:
        <script_dir>/naturalearth_lowres/ne_110m_admin_0_countries.shp
    """
    import requests
    import zipfile
    import io

    script_dir = os.path.dirname(os.path.abspath(__file__))
    ne_dir = os.path.join(script_dir, "naturalearth_lowres")
    shp_path = os.path.join(ne_dir, "ne_110m_admin_0_countries.shp")

    # If not downloaded yet → download + extract
    if not os.path.exists(shp_path):
        print("Downloading Natural Earth shapefile...")
        os.makedirs(ne_dir, exist_ok=True)

        url = "https://naciscdn.org/naturalearth/110m/cultural/ne_110m_admin_0_countries.zip"
        r = requests.get(url)
        if r.status_code != 200:
            raise RuntimeError(f"Failed to download Natural Earth shapefile. Status={r.status_code}")

        z = zipfile.ZipFile(io.BytesIO(r.content))
        z.extractall(ne_dir)
        print("Downloaded and extracted Natural Earth data.")

    # Load with GeoPandas
    world = gpd.read_file(shp_path)[["geometry", "NAME", "ISO_A3"]].copy()

    # Normalize column names to match old code
    world = world.rename(columns={"NAME": "name", "ISO_A3": "iso_a3"})
    return world

# -----------------------------
# Build day -> set(alpha3) mapping
# -----------------------------
def build_daily_country_map(outages_df):
    # For each outage, mark the start date (date only) as the outage day
    # If an outage spans multiple days we mark each calendar day it touches.
    day_to_countries = defaultdict(set)
    for _, row in outages_df.iterrows():
        iso3 = alpha2_to_iso3(row["alpha2"])
        if iso3 is None:
            # log or skip
            # print(f"Warning: can't map alpha2 {row['alpha2']} to iso3")
            continue
        start = row["start"].date()
        end = row["end"].date()
        cur = start
        while cur <= end:
            day_to_countries[cur].add(iso3)
            cur = cur + timedelta(days=1)
    if not day_to_countries:
        raise ValueError("No outages parsed / no valid country codes found. Check the input file.")
    return day_to_countries

# -----------------------------
# Make frames and assemble GIF
# -----------------------------
def make_frames_and_gif(day_to_countries, world_gdf, outgif_path):
    # Create a sorted list of days
    days = sorted(day_to_countries.keys())
    min_day, max_day = days[0], days[-1]
    # To include full continuous timeline, include days with no outages as well
    total_days = (max_day - min_day).days + 1
    full_days = [min_day + timedelta(days=i) for i in range(total_days)]

    # Precompute a mapping from iso3 to geometry index for faster plotting
    world_indexed = world_gdf.set_index("iso_a3", drop=False)

    frame_paths = []
    for i, day in enumerate(full_days):
        highlight_iso3_set = day_to_countries.get(day, set())
        # plot map
        fig, ax = plt.subplots(1, 1, figsize=FIGSIZE)
        # white background
        ax.set_facecolor("white")
        # plot base map: light edge color, no fill (white)
        world_gdf.plot(ax=ax, color="white", edgecolor="black", linewidth=0.4)
        # plot highlights: match by iso_a3
        # filter only iso3 that exist in world_gdf
        existing_iso3 = [c for c in highlight_iso3_set if c in world_indexed.index]
        if existing_iso3:
            to_highlight = world_indexed.loc[existing_iso3]
            # to_highlight might be a DataFrame or Series depending on single item
            try:
                to_highlight.plot(ax=ax, color="red", edgecolor="black", linewidth=0.5)
            except Exception:
                # if single row Series -> convert to DataFrame
                gpd.GeoDataFrame([to_highlight]).plot(ax=ax, color="red", edgecolor="black", linewidth=0.5)

        # Title with date
        ax.set_title(f"Outages on {day.isoformat()}", fontsize=16)
        ax.axis('off')  # turn off axes
        # tight layout
        plt.tight_layout()

        # Save frame
        frame_path = os.path.join(TMP_DIR, f"frame_{i:05d}.png")
        plt.savefig(frame_path, dpi=150, bbox_inches='tight', pad_inches=0.03)
        plt.close(fig)
        frame_paths.append(frame_path)

    # Compute per-frame duration so total GIF ~ TOTAL_GIF_SECONDS
    num_frames = len(frame_paths)
    if num_frames == 0:
        raise ValueError("No frames created.")
    per_frame_duration = TOTAL_GIF_SECONDS / num_frames

    # Read frames and create GIF
    images = []
    for p in frame_paths:
        img = imageio.imread(p)
        images.append(img)
    # imageio.mimsave accepts 'duration' as seconds per frame (float)
    imageio.mimsave(outgif_path, images, duration=per_frame_duration)
    return outgif_path

# -----------------------------
# Main
# -----------------------------
def main():
    if not os.path.exists(INPUT_PATH):
        raise FileNotFoundError(f"Input file not found: {INPUT_PATH}\nPlease check the hardcoded path at top of script.")

    print("Parsing outages file...")
    outages_df = parse_outages(INPUT_PATH)
    if outages_df.empty:
        raise ValueError("Parsed outage DataFrame is empty. Check the input file format and the regex in the script.")

    print(f"Parsed {len(outages_df)} outage records (may include multiple per country).")
    print("Converting country codes and building daily mapping...")
    day_to_countries = build_daily_country_map(outages_df)

    print("Loading world polygons (naturalearth_lowres from geopandas)...")
    world = load_world()

    print("Making frames and assembling GIF (this may take a while for many days)...")
    gif_path = make_frames_and_gif(day_to_countries, world, OUTPUT_GIF)

    print(f"GIF created: {gif_path}")
    print(f"Temporary frames directory (can be removed): {TMP_DIR}")

if __name__ == "__main__":
    main()
