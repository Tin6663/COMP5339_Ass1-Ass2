#!/usr/bin/env python3
"""
═══════════════════════════════════════════════════════════════════════════════
STEP 1: Retrieve Data from OpenElectricity API
═══════════════════════════════════════════════════════════════════════════════

Purpose:
    Fetch facility power/emissions and market price/demand data from the
    OpenElectricity API. Retrieves 5-minute interval data for all NEM facilities
    between configurable start and end timestamps.

Task Coverage:
    - Task 1: Data Retrieval (per-facility power, emissions, per-market price/demand)
    - Task 2: Data caching (writes to CSV files)

Prerequisites:
    - Internet connection
    - Valid API token (default provided or via OPEN_ELECTRICITY_API_TOKEN env var)
    - requests library installed (pip install requests)

API Limits:
    - Free tier: 500 requests/day
    - Strategy: Batches facilities (30 per request) to stay within limit

Usage:
    python src/step1_retrieve_openelectricity_data.py [OPTIONS]

    Options:
        --start "2025-10-01T00:00:00"  # Start datetime
        --end "2025-10-08T00:00:00"    # End datetime (exclusive)
        --batch-size 30                 # Facilities per request

Output Files:
    - data/raw/nem_facilities_metadata.csv
    - data/processed/nem_facility_power_emissions_5min.csv
    - data/processed/nem_market_price_demand_5min.csv

Next Step:
    → Step 3: Publish data to MQTT broker
"""

from __future__ import annotations

import argparse
import csv
import itertools
import os
import sys
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Dict, Iterable, List, Tuple

import requests

API_BASE = "https://api.openelectricity.org.au/v4"
DEFAULT_NETWORK = "NEM"
DEFAULT_API_TOKEN = "oe_3ZNUx6GYFgFoPqHAc7DV2Hwk"
DEFAULT_START = "2025-10-01T00:00:00"
DEFAULT_END_EXCLUSIVE = "2025-10-08T00:00:00"
MARKET_REGIONS = ("NSW1", "QLD1", "VIC1", "SA1", "TAS1")
FACILITY_BATCH_SIZE = 30  # empirically below the API's upper bound


class APIError(RuntimeError):
    """Raised when the OpenElectricity API signals a failure."""


@dataclass
class Facility:
    code: str
    name: str
    network_region: str
    latitude: float | None
    longitude: float | None
    unit_codes: List[str]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Retrieve OpenElectricity facility and market data for the NEM network."
    )
    parser.add_argument("--token", help="API token (defaults to OPEN_ELECTRICITY_API_TOKEN env var).")
    parser.add_argument(
        "--start",
        default=DEFAULT_START,
        help=f"ISO8601 start datetime (network local time). Default: {DEFAULT_START}",
    )
    parser.add_argument(
        "--end",
        default=DEFAULT_END_EXCLUSIVE,
        help=f"ISO8601 exclusive end datetime (network local time). Default: {DEFAULT_END_EXCLUSIVE}",
    )
    parser.add_argument(
        "--network",
        default=DEFAULT_NETWORK,
        help=f"Network code to query. Default: {DEFAULT_NETWORK}",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=FACILITY_BATCH_SIZE,
        help=f"Facility codes per request. Default: {FACILITY_BATCH_SIZE}",
    )
    parser.add_argument(
        "--sleep",
        type=float,
        default=0.2,
        help="Seconds to sleep between API requests (helps avoid sudden bursts). Default: 0.2",
    )
    parser.add_argument(
        "--output-dir",
        default="data/processed",
        help="Directory where processed CSV files will be written. Default: data/processed",
    )
    parser.add_argument(
        "--metadata-path",
        default="data/raw/nem_facilities_metadata.csv",
        help="Path to save facility metadata CSV. Default: data/raw/nem_facilities_metadata.csv",
    )
    return parser.parse_args()


def get_token(args: argparse.Namespace) -> str:
    token = args.token or os.getenv("OPEN_ELECTRICITY_API_TOKEN") or DEFAULT_API_TOKEN
    if not token:
        raise SystemExit(
            "Error: API token not provided. Supply via --token or OPEN_ELECTRICITY_API_TOKEN env var."
        )
    return token


def api_get(
    path: str,
    token: str,
    params: Iterable[Tuple[str, str]] | Dict[str, str] | None = None,
    retries: int = 3,
    backoff: float = 0.5,
) -> Dict:
    url = f"{API_BASE}{path}"
    headers = {"Authorization": f"Bearer {token}"}
    last_exc: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            response = requests.get(url, headers=headers, params=params, timeout=60)
        except requests.RequestException as exc:  # network or timeout issues
            last_exc = exc
            time.sleep(backoff * attempt)
            continue

        if response.status_code == 429:
            retry_after = float(response.headers.get("Retry-After", "1"))
            time.sleep(max(retry_after, backoff * attempt))
            continue

        if not response.ok:
            last_exc = APIError(f"API request failed ({response.status_code}): {response.text}")
            time.sleep(backoff * attempt)
            continue

        payload = response.json()
        if not payload.get("success", True):
            raise APIError(payload.get("error", "Unknown API error"))
        return payload

    if last_exc:
        raise APIError(f"Failed to call {url}: {last_exc}") from last_exc
    raise APIError(f"Failed to call {url} after {retries} attempts")


def fetch_facilities(token: str, network: str) -> List[Facility]:
    payload = api_get("/facilities/", token=token)
    facilities: List[Facility] = []
    for entry in payload.get("data", []):
        if entry.get("network_id") != network:
            continue
        units = entry.get("units") or []
        facilities.append(
            Facility(
                code=entry["code"],
                name=entry.get("name", ""),
                network_region=entry.get("network_region") or "",
                latitude=(entry.get("location") or {}).get("lat"),
                longitude=(entry.get("location") or {}).get("lng"),
                unit_codes=[unit["code"] for unit in units if "code" in unit],
            )
        )
    if not facilities:
        raise APIError(f"No facilities returned for network {network}")
    return facilities


def write_facilities_metadata(path: Path, facilities: List[Facility]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as csvfile:
        writer = csv.writer(csvfile)
        writer.writerow(
            ["facility_code", "facility_name", "network_region", "latitude", "longitude", "unit_codes"]
        )
        for facility in facilities:
            writer.writerow(
                [
                    facility.code,
                    facility.name,
                    facility.network_region,
                    facility.latitude if facility.latitude is not None else "",
                    facility.longitude if facility.longitude is not None else "",
                    " ".join(facility.unit_codes),
                ]
            )


def chunked(seq: List[str], size: int) -> Iterable[List[str]]:
    it = iter(seq)
    while True:
        chunk = list(itertools.islice(it, size))
        if not chunk:
            return
        yield chunk


def fetch_facility_metrics(
    token: str,
    network: str,
    facility_codes: List[str],
    date_start: str,
    date_end: str,
) -> Dict[str, Dict[Tuple[str, str], float]]:
    params: List[Tuple[str, str]] = [("metrics", "power"), ("metrics", "emissions")]
    params.extend(("facility_code", code) for code in facility_codes)
    params.append(("date_start", date_start))
    params.append(("date_end", date_end))
    payload = api_get(f"/data/facilities/{network}", token=token, params=params)
    metrics: Dict[str, Dict[Tuple[str, str], float]] = {
        "power": defaultdict(float),
        "emissions": defaultdict(float),
    }

    for metric_entry in payload.get("data", []):
        metric_name = metric_entry.get("metric")
        if metric_name not in metrics:
            continue
        for result in metric_entry.get("results", []):
            unit_code = (result.get("columns") or {}).get("unit_code")
            if not unit_code:
                continue
            for timestamp, value in result.get("data", []):
                if value is None:
                    continue
                # key: (timestamp, unit_code)
                metrics[metric_name][(timestamp, unit_code)] += float(value)
    return metrics


def aggregate_by_facility(
    facilities: List[Facility],
    collected_metrics: List[Dict[str, Dict[Tuple[str, str], float]]],
) -> List[Dict[str, str | float]]:
    unit_to_facility: Dict[str, Facility] = {}
    for facility in facilities:
        for unit_code in facility.unit_codes:
            unit_to_facility[unit_code] = facility

    power_totals: Dict[Tuple[str, str], float] = defaultdict(float)
    emission_totals: Dict[Tuple[str, str], float] = defaultdict(float)

    for metrics in collected_metrics:
        for (timestamp, unit_code), value in metrics["power"].items():
            facility = unit_to_facility.get(unit_code)
            if not facility:
                continue
            key = (timestamp, facility.code)
            power_totals[key] += value
        for (timestamp, unit_code), value in metrics["emissions"].items():
            facility = unit_to_facility.get(unit_code)
            if not facility:
                continue
            key = (timestamp, facility.code)
            emission_totals[key] += value

    records: List[Dict[str, str | float]] = []
    all_keys = set(power_totals.keys()) | set(emission_totals.keys())
    facilities_by_code = {facility.code: facility for facility in facilities}
    for timestamp, facility_code in sorted(all_keys):
        facility = facilities_by_code.get(facility_code)
        if not facility:
            continue
        records.append(
            {
                "timestamp": timestamp,
                "facility_code": facility.code,
                "facility_name": facility.name,
                "network_region": facility.network_region,
                "power_MW": round(power_totals.get((timestamp, facility_code), 0.0), 6),
                "emissions_tonnes": round(emission_totals.get((timestamp, facility_code), 0.0), 6),
            }
        )
    return records


def write_facility_timeseries(path: Path, records: List[Dict[str, str | float]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "timestamp",
        "facility_code",
        "facility_name",
        "network_region",
        "power_MW",
        "emissions_tonnes",
    ]
    with path.open("w", newline="") as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)


def write_market_timeseries(path: Path, rows: List[Dict[str, str | float]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = ["timestamp", "network_region", "price_per_MWh", "demand_MW"]
    with path.open("w", newline="") as csvfile:
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def fetch_market_data(
    token: str,
    network: str,
    regions: Iterable[str],
    date_start: str,
    date_end: str,
) -> List[Dict[str, str | float]]:
    rows: List[Dict[str, str | float]] = []
    for region in regions:
        params = [
            ("metrics", "price"),
            ("metrics", "demand"),
            ("network_region", region),
            ("date_start", date_start),
            ("date_end", date_end),
        ]
        payload = api_get(f"/market/network/{network}", token=token, params=params)
        metric_series: Dict[str, Dict[str, float]] = {"price": {}, "demand": {}}
        for metric_entry in payload.get("data", []):
            metric_name = metric_entry.get("metric")
            if metric_name not in metric_series:
                continue
            for result in metric_entry.get("results", []):
                for timestamp, value in result.get("data", []):
                    if value is None:
                        continue
                    metric_series[metric_name][timestamp] = float(value)
        timestamps = sorted(metric_series["price"].keys() | metric_series["demand"].keys())
        for timestamp in timestamps:
            rows.append(
                {
                    "timestamp": timestamp,
                    "network_region": region,
                    "price_per_MWh": round(metric_series["price"].get(timestamp, 0.0), 6),
                    "demand_MW": round(metric_series["demand"].get(timestamp, 0.0), 6),
                }
            )
    return rows


def main() -> None:
    args = parse_args()
    token = get_token(args)

    try:
        datetime.strptime(args.start, "%Y-%m-%dT%H:%M:%S")
        datetime.strptime(args.end, "%Y-%m-%dT%H:%M:%S")
    except ValueError as exc:
        raise SystemExit(f"Invalid datetime format: {exc}")

    print(f"Fetching facilities metadata for network {args.network} …", flush=True)
    facilities = fetch_facilities(token, args.network.upper())
    print(f"Retrieved {len(facilities)} facilities.")
    write_facilities_metadata(Path(args.metadata_path), facilities)

    # Prepare to collect facility metrics
    collected_metrics: List[Dict[str, Dict[Tuple[str, str], float]]] = []
    unit_count = sum(len(f.unit_codes) for f in facilities)
    print(f"Total units mapped to facilities: {unit_count}")

    facility_codes = [facility.code for facility in facilities]
    total_batches = (len(facility_codes) + args.batch_size - 1) // args.batch_size

    for batch_num, batch in enumerate(chunked(facility_codes, args.batch_size), start=1):
        print(f"Requesting facility batch {batch_num}/{total_batches} ({len(batch)} facilities)…", flush=True)
        metrics = fetch_facility_metrics(
            token=token,
            network=args.network.upper(),
            facility_codes=batch,
            date_start=args.start,
            date_end=args.end,
        )
        collected_metrics.append(metrics)
        time.sleep(args.sleep)

    print("Aggregating unit-level data to facility level…", flush=True)
    facility_records = aggregate_by_facility(facilities, collected_metrics)
    output_dir = Path(args.output_dir)
    facility_path = output_dir / "nem_facility_power_emissions_5min.csv"
    write_facility_timeseries(facility_path, facility_records)
    print(f"Wrote facility power/emissions data to {facility_path} ({len(facility_records)} rows).")

    print("Fetching per-region market price and demand…", flush=True)
    market_rows = fetch_market_data(
        token=token,
        network=args.network.upper(),
        regions=MARKET_REGIONS,
        date_start=args.start,
        date_end=args.end,
    )
    market_path = output_dir / "nem_market_price_demand_5min.csv"
    write_market_timeseries(market_path, market_rows)
    print(f"Wrote market price/demand data to {market_path} ({len(market_rows)} rows).")

    print("Data retrieval completed successfully.")


if __name__ == "__main__":
    try:
        main()
    except APIError as err:
        print(f"API error: {err}", file=sys.stderr)
        sys.exit(1)
    except KeyboardInterrupt:
        print("Execution interrupted by user.", file=sys.stderr)
        sys.exit(130)
