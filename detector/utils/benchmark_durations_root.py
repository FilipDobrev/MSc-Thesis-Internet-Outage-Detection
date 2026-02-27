#!/usr/bin/env python3
"""
DNS Measurement Data Fetcher
Fetches DNS measurement data from RIPE Atlas API in parallel 7-day batches.
"""

import os
import json
import gzip
import requests
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
import time

# ============================================================================
# CONFIGURATION - Modify these parameters as needed
# ============================================================================

# RIPE Atlas API Configuration
MSM_ID = "10301"  # Replace with your measurement ID (e.g., for K-root use appropriate MSM_ID)
API_URL_TEMPLATE = "https://atlas.ripe.net/api/v2/measurements/{msm_id}/results?start={start_ts}&stop={end_ts}"

# Date Range Configuration
START_DATE = datetime(2025, 1, 1, 0, 0, 0)  # January 1, 2025 00:00:00
END_DATE = datetime(2026, 1, 1, 0, 0, 0)  # January 1, 2026 00:00:00
BATCH_DAYS = 7  # Number of days per batch

# Output Configuration
OUTPUT_DIR = r"D:\Uni\Master-Thesis\atlas-outage-detection\detector\data\roots\2025"
ROOT_NAME = "K-root_dns"  # Prefix for output files
FILE_EXTENSION = ".json.gz"  # File extension for output

# Parallelization Configuration
MAX_WORKERS = 10  # Number of parallel requests (adjust based on API rate limits)
REQUEST_TIMEOUT = 300  # Timeout for each request in seconds
RETRY_ATTEMPTS = 3  # Number of retry attempts for failed requests
RETRY_DELAY = 5  # Delay between retries in seconds


# ============================================================================
# Helper Functions
# ============================================================================

def datetime_to_timestamp(dt):
    """Convert datetime to Unix timestamp."""
    return int(dt.timestamp())


def generate_batches(start_date, end_date, batch_days):
    """
    Generate list of batch tuples (start_dt, end_dt, start_ts, end_ts).
    """
    batches = []
    current_start = start_date

    while current_start < end_date:
        current_end = min(current_start + timedelta(days=batch_days), end_date)
        start_ts = datetime_to_timestamp(current_start)
        end_ts = datetime_to_timestamp(current_end)

        batches.append({
            'start_dt': current_start,
            'end_dt': current_end,
            'start_ts': start_ts,
            'end_ts': end_ts
        })

        current_start = current_end

    return batches


def generate_filename(root_name, start_ts, end_ts, extension):
    """Generate output filename based on template."""
    return f"{root_name}_{start_ts}_{end_ts}{extension}"


def fetch_batch(batch_info, msm_id, output_dir, root_name, extension, retry_attempts, retry_delay, timeout):
    """
    Fetch data for a single batch and save to compressed file.
    """
    start_ts = batch_info['start_ts']
    end_ts = batch_info['end_ts']
    start_dt = batch_info['start_dt']
    end_dt = batch_info['end_dt']

    url = API_URL_TEMPLATE.format(msm_id=msm_id, start_ts=start_ts, end_ts=end_ts)
    filename = generate_filename(root_name, start_ts, end_ts, extension)
    filepath = os.path.join(output_dir, filename)

    # Check if file already exists
    if os.path.exists(filepath):
        print(f"✓ [SKIP] {filename} already exists")
        return {
            'success': True,
            'filename': filename,
            'start_dt': start_dt,
            'end_dt': end_dt,
            'skipped': True
        }

    print(f"→ [FETCH] {url}")
    print(f"  Range: {start_dt.strftime('%Y-%m-%d %H:%M:%S')} to {end_dt.strftime('%Y-%m-%d %H:%M:%S')}")

    # Retry logic
    for attempt in range(retry_attempts):
        try:
            response = requests.get(url, timeout=timeout)
            response.raise_for_status()

            data = response.json()

            # Save as compressed JSON
            with gzip.open(filepath, 'wt', encoding='utf-8') as f:
                json.dump(data, f)

            file_size = os.path.getsize(filepath) / (1024 * 1024)  # Size in MB
            print(f"✓ [SAVED] {filename} ({file_size:.2f} MB)")

            return {
                'success': True,
                'filename': filename,
                'start_dt': start_dt,
                'end_dt': end_dt,
                'size_mb': file_size,
                'skipped': False
            }

        except requests.exceptions.RequestException as e:
            if attempt < retry_attempts - 1:
                print(f"✗ [RETRY {attempt + 1}/{retry_attempts}] {filename}: {str(e)}")
                time.sleep(retry_delay)
            else:
                print(f"✗ [FAILED] {filename}: {str(e)}")
                return {
                    'success': False,
                    'filename': filename,
                    'start_dt': start_dt,
                    'end_dt': end_dt,
                    'error': str(e)
                }
        except Exception as e:
            print(f"✗ [ERROR] {filename}: {str(e)}")
            return {
                'success': False,
                'filename': filename,
                'start_dt': start_dt,
                'end_dt': end_dt,
                'error': str(e)
            }


def main():
    """Main execution function."""
    print("=" * 80)
    print("DNS Measurement Data Fetcher - 2025 Full Year")
    print("=" * 80)
    print(f"\nConfiguration:")
    print(f"  Measurement ID: {MSM_ID}")
    print(f"  Date Range: {START_DATE.strftime('%Y-%m-%d')} to {END_DATE.strftime('%Y-%m-%d')}")
    print(f"  Batch Size: {BATCH_DAYS} days")
    print(f"  Output Directory: {OUTPUT_DIR}")
    print(f"  Root Name: {ROOT_NAME}")
    print(f"  Max Workers: {MAX_WORKERS}")
    print(f"  Request Timeout: {REQUEST_TIMEOUT}s")
    print(f"  Retry Attempts: {RETRY_ATTEMPTS}")
    print()

    # Create output directory if it doesn't exist
    Path(OUTPUT_DIR).mkdir(parents=True, exist_ok=True)
    print(f"✓ Output directory ready: {OUTPUT_DIR}\n")

    # Generate batches
    batches = generate_batches(START_DATE, END_DATE, BATCH_DAYS)
    total_batches = len(batches)
    print(f"Generated {total_batches} batches of {BATCH_DAYS} days each\n")

    print("=" * 80)
    print("Starting parallel fetch...")
    print("=" * 80)
    print()

    # Execute parallel fetching
    results = []
    start_time = time.time()

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        # Submit all batch fetch tasks
        future_to_batch = {
            executor.submit(
                fetch_batch,
                batch,
                MSM_ID,
                OUTPUT_DIR,
                ROOT_NAME,
                FILE_EXTENSION,
                RETRY_ATTEMPTS,
                RETRY_DELAY,
                REQUEST_TIMEOUT
            ): batch for batch in batches
        }

        # Process completed tasks
        for future in as_completed(future_to_batch):
            result = future.result()
            results.append(result)

    end_time = time.time()
    elapsed_time = end_time - start_time

    # Summary
    print()
    print("=" * 80)
    print("SUMMARY")
    print("=" * 80)

    successful = [r for r in results if r['success']]
    failed = [r for r in results if not r['success']]
    skipped = [r for r in results if r.get('skipped', False)]
    downloaded = [r for r in results if r['success'] and not r.get('skipped', False)]

    print(f"\nTotal Batches: {total_batches}")
    print(f"  ✓ Successful: {len(successful)}")
    print(f"    - Downloaded: {len(downloaded)}")
    print(f"    - Skipped (already exist): {len(skipped)}")
    print(f"  ✗ Failed: {len(failed)}")
    print(f"\nElapsed Time: {elapsed_time:.2f} seconds ({elapsed_time / 60:.2f} minutes)")

    if downloaded:
        total_size = sum(r.get('size_mb', 0) for r in downloaded)
        print(f"Total Data Downloaded: {total_size:.2f} MB")

    if failed:
        print("\nFailed Batches:")
        for r in failed:
            print(f"  ✗ {r['filename']}: {r.get('error', 'Unknown error')}")

    print()
    print("=" * 80)
    print("Process completed!")
    print("=" * 80)


if __name__ == "__main__":
    main()