#!/bin/sh

# -----------------------------
# Config
# -----------------------------
# Reference timestamp (adjust as needed)
BASE_TIMESTAMP=1745830822

# Root server measurements (space-separated list)
ROOT_SERVERS="10301"

# Time intervals in seconds to test
# 1h, 4h, 12h, 24h, 3d, 1w
INTERVALS="3600 14400 43200 86400 259200 604800"

# -----------------------------
# Script
# -----------------------------

for MSM_ID in $ROOT_SERVERS; do
    echo "========================================"
    echo "Benchmarking Measurement ID: $MSM_ID"
    echo "========================================"
    echo ""
    echo "Duration     | Time (s) | Size (bytes) | MB/s"
    echo "---------------------------------------------------"

    for INTERVAL in $INTERVALS; do
        END=$((BASE_TIMESTAMP + INTERVAL))
        URL="https://atlas.ripe.net/api/v2/measurements/$MSM_ID/results?start=$BASE_TIMESTAMP&stop=$END"

        TMPFILE=$(mktemp)

        # Fetch and measure time
        TIME_RAW=$(curl -s -w "%{time_total}" -o "$TMPFILE" "$URL")
        SIZE_BYTES=$(wc -c < "$TMPFILE")

        # Calculate MB/s
        SIZE_MB=$(echo "scale=6; $SIZE_BYTES / 1048576" | bc)
        MB_PER_SEC=$(echo "scale=4; $SIZE_MB / $TIME_RAW" | bc)

        # Format duration
        if [ "$INTERVAL" -lt 3600 ]; then
            DURATION="${INTERVAL}s"
        elif [ "$INTERVAL" -lt 86400 ]; then
            HOURS=$((INTERVAL / 3600))
            DURATION="${HOURS}h"
        else
            DAYS=$((INTERVAL / 86400))
            DURATION="${DAYS}d"
        fi

        printf "%-12s | %-8s | %-12s | %s\n" "$DURATION" "$TIME_RAW" "$SIZE_BYTES" "$MB_PER_SEC"

        rm -f "$TMPFILE"
    done

    echo ""
done
