#!/bin/sh

# -----------------------------
# Config
# -----------------------------
START_TIMESTAMP=1745830822
END_TIMESTAMP=1745880822

# Provide measurement IDs here:
MEASUREMENTS="7000 1001 10301 1010"

# RIPE Atlas Results API endpoint
API_BASE="https://atlas.ripe.net/api/v2/measurements"

# -----------------------------
# Script
# -----------------------------

echo "Comparing measurements from $START_TIMESTAMP to $END_TIMESTAMP"
echo "Measurements: $MEASUREMENTS"
echo ""
echo "Measurement |  Response Time (s)  |  JSON Size (bytes)"
echo "--------------------------------------------------------"

for MSM in $MEASUREMENTS; do
    URL="$API_BASE/$MSM/results?start=$START_TIMESTAMP&stop=$END_TIMESTAMP"

    # Use curl to measure time & download the JSON silently
    # -s silent
    # -w output time_total to stderr
    # -o saves the JSON to a temp file
    TMPFILE=$(mktemp)

    TIME_RAW=$(curl -s -w "%{time_total}" -o "$TMPFILE" "$URL")
    SIZE_BYTES=$(wc -c < "$TMPFILE")

    # Print the result
    printf "%-11s | %-18s | %-18s\n" "$MSM" "$TIME_RAW" "$SIZE_BYTES"

    # Remove temporary file
    rm -f "$TMPFILE"
done
