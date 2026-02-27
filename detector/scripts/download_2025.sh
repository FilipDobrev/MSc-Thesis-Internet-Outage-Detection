#!/bin/bash

################################################################################
# DNS Measurement Data Fetcher - Simple Shell Script Version
# Fetches DNS measurement data using curl with background processes
# (No GNU parallel required - uses only standard bash features)
################################################################################

# ============================================================================
# CONFIGURATION - Modify these parameters as needed
# ============================================================================

# RIPE Atlas API Configuration
MSM_ID="10301"  # Replace with your measurement ID

# Date Range Configuration
START_DATE="2025-01-01 00:00:00"  # January 1, 2025
END_DATE="2026-01-01 00:00:00"    # January 1, 2026
BATCH_DAYS=1                       # Number of days per batch

# Output Configuration
OUTPUT_DIR="D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\roots\2025"
ROOT_NAME="K-root_dns"             # Prefix for output files

# Parallelization Configuration
MAX_PARALLEL=11                    # Number of parallel curl requests
CURL_TIMEOUT=3000                  # Timeout for each request in seconds
RETRY_ATTEMPTS=3                   # Number of retry attempts

# ============================================================================
# Color output
# ============================================================================
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

# ============================================================================
# Helper Functions
# ============================================================================

date_to_timestamp() {
    date -d "$1" +%s 2>/dev/null || date -j -f "%Y-%m-%d %H:%M:%S" "$1" +%s 2>/dev/null
}

# Fetch a single batch
fetch_batch() {
    local start_ts=$1
    local end_ts=$2

    local url="https://atlas.ripe.net/api/v2/measurements/${MSM_ID}/results?start=${start_ts}&stop=${end_ts}"
    local filename="${ROOT_NAME}_${start_ts}_${end_ts}.json.gz"
    local filepath="${OUTPUT_DIR}/${filename}"
    local temp_file="${filepath}.tmp"

    # Check if file already exists
    if [ -f "$filepath" ]; then
        echo -e "${GREEN}✓ [SKIP]${NC} ${filename} already exists"
        return 0
    fi

    # Print the URL being fetched
    echo -e "${YELLOW}→ [FETCH]${NC} ${url}"
    local start_date=$(date -d "@${start_ts}" "+%Y-%m-%d %H:%M:%S" 2>/dev/null || date -r ${start_ts} "+%Y-%m-%d %H:%M:%S" 2>/dev/null)
    local end_date=$(date -d "@${end_ts}" "+%Y-%m-%d %H:%M:%S" 2>/dev/null || date -r ${end_ts} "+%Y-%m-%d %H:%M:%S" 2>/dev/null)
    echo "  Range: ${start_date} to ${end_date}"

    # Fetch with retry logic
    local attempt=1
    while [ $attempt -le $RETRY_ATTEMPTS ]; do
        if curl -f -s -S --max-time $CURL_TIMEOUT "$url" | gzip > "$temp_file" 2>/dev/null; then
            local size=$(stat -f%z "$temp_file" 2>/dev/null || stat -c%s "$temp_file" 2>/dev/null)

            if [ "$size" -gt 20 ]; then
                mv "$temp_file" "$filepath"
                local size_mb=$(echo "scale=2; $size / 1048576" | bc 2>/dev/null || echo "?")
                echo -e "${GREEN}✓ [SAVED]${NC} ${filename} (${size_mb} MB)"
                return 0
            else
                echo -e "${RED}✗ [EMPTY]${NC} ${filename}"
                rm -f "$temp_file"
                return 1
            fi
        else
            if [ $attempt -lt $RETRY_ATTEMPTS ]; then
                echo -e "${RED}✗ [RETRY ${attempt}/${RETRY_ATTEMPTS}]${NC} ${filename}"
                sleep 5
            else
                echo -e "${RED}✗ [FAILED]${NC} ${filename}"
                rm -f "$temp_file"
                return 1
            fi
        fi
        attempt=$((attempt + 1))
    done

    return 1
}

# ============================================================================
# Main Script
# ============================================================================

echo -e "${BLUE}================================================================================${NC}"
echo -e "${BLUE}DNS Measurement Data Fetcher - 2025 Full Year${NC}"
echo -e "${BLUE}================================================================================${NC}"
echo ""
echo "Configuration:"
echo "  Measurement ID: ${MSM_ID}"
echo "  Date Range: ${START_DATE} to ${END_DATE}"
echo "  Batch Size: ${BATCH_DAYS} days"
echo "  Output Directory: ${OUTPUT_DIR}"
echo "  Root Name: ${ROOT_NAME}"
echo "  Max Parallel: ${MAX_PARALLEL}"
echo "  Request Timeout: ${CURL_TIMEOUT}s"
echo "  Retry Attempts: ${RETRY_ATTEMPTS}"
echo ""

# Check for required commands
if ! command -v curl &> /dev/null; then
    echo -e "${RED}✗ curl is not installed. Please install curl first.${NC}"
    exit 1
fi

if ! command -v gzip &> /dev/null; then
    echo -e "${RED}✗ gzip is not installed. Please install gzip first.${NC}"
    exit 1
fi

# Create output directory
mkdir -p "$OUTPUT_DIR"
echo -e "${GREEN}✓ Output directory ready: ${OUTPUT_DIR}${NC}"
echo ""

# Generate batches
start_ts=$(date_to_timestamp "$START_DATE")
end_ts=$(date_to_timestamp "$END_DATE")
batch_seconds=$((BATCH_DAYS * 86400))

current_start=$start_ts
batches=()

while [ $current_start -lt $end_ts ]; do
    current_end=$((current_start + batch_seconds))

    if [ $current_end -gt $end_ts ]; then
        current_end=$end_ts
    fi

    batches+=("$current_start $current_end")
    current_start=$current_end
done

total_batches=${#batches[@]}
echo "Generated ${total_batches} batches of ${BATCH_DAYS} days each"
echo ""

echo -e "${BLUE}================================================================================${NC}"
echo -e "${BLUE}Starting parallel fetch...${NC}"
echo -e "${BLUE}================================================================================${NC}"
echo ""

START_TIME=$(date +%s)

# Process batches with controlled parallelism
running=0
for batch in "${batches[@]}"; do
    read -r start end <<< "$batch"

    # Wait if we've reached max parallel jobs
    while [ $running -ge $MAX_PARALLEL ]; do
        sleep 1
        running=$(jobs -r | wc -l)
    done

    # Start fetch in background
    fetch_batch "$start" "$end" &
    running=$((running + 1))
done

# Wait for all background jobs to complete
wait

END_TIME=$(date +%s)
ELAPSED=$((END_TIME - START_TIME))

# Summary
echo ""
echo -e "${BLUE}================================================================================${NC}"
echo -e "${BLUE}SUMMARY${NC}"
echo -e "${BLUE}================================================================================${NC}"
echo ""

SUCCESSFUL=$(find "$OUTPUT_DIR" -name "${ROOT_NAME}_*.json.gz" -type f 2>/dev/null | wc -l)
FAILED=$((total_batches - SUCCESSFUL))

echo "Total Batches: ${total_batches}"
echo -e "${GREEN}✓ Successful: ${SUCCESSFUL}${NC}"

if [ $FAILED -gt 0 ]; then
    echo -e "${RED}✗ Failed: ${FAILED}${NC}"
fi

echo ""
echo "Elapsed Time: ${ELAPSED} seconds ($((ELAPSED / 60)) minutes)"

# Calculate total size
if [ $SUCCESSFUL -gt 0 ]; then
    TOTAL_SIZE=$(find "$OUTPUT_DIR" -name "${ROOT_NAME}_*.json.gz" -type f -exec stat -f%z {} \; 2>/dev/null | awk '{s+=$1} END {print s}' || \
                 find "$OUTPUT_DIR" -name "${ROOT_NAME}_*.json.gz" -type f -exec stat -c%s {} \; 2>/dev/null | awk '{s+=$1} END {print s}')
    TOTAL_SIZE_MB=$(echo "scale=2; $TOTAL_SIZE / 1048576" | bc 2>/dev/null || echo "?")
    echo "Total Data Downloaded: ${TOTAL_SIZE_MB} MB"
fi

echo ""
echo -e "${BLUE}================================================================================${NC}"
echo -e "${BLUE}Process completed!${NC}"
echo -e "${BLUE}================================================================================${NC}"