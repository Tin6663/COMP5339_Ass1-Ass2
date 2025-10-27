#!/usr/bin/env python3
"""
═══════════════════════════════════════════════════════════════════════════════
STEP 4.1: Build NEM ↔️ NGER Facility Crosswalk
═══════════════════════════════════════════════════════════════════════════════

Purpose:
    Combine Assignment 1 NGER facility metadata with the Assignment 2 NEM
    facility list to provide enriched attributes (fuel type, emission intensity,
    historic emissions) for the Step 4 dashboard.

Inputs:
    - data/raw/nem_facilities_metadata.csv
    - comp5339_Ass1_result/tut16_group1.db (DuckDB) → table nger_facility_year
    - Optional: data/processed/facility_name_overrides.csv

Output:
    - data/processed/facility_crosswalk.csv

Usage:
    python src/step4.1_build_crosswalk.py \
        --duckdb comp5339_Ass1_result/tut16_group1.db \
        --nem-meta data/raw/nem_facilities_metadata.csv

Notes:
    - Falls back gracefully if overrides are absent or some facilities cannot
      be matched (they appear with match_type="none").
    - Uses RapidFuzz token sort ratio for fuzzy matching (default cutoff 88).
"""

from __future__ import annotations

import argparse
import logging
import re
from pathlib import Path
from typing import Dict, Optional

import duckdb
import pandas as pd
from rapidfuzz import fuzz, process

DEFAULT_DUCKDB = "comp5339_Ass1_result/tut16_group1.db"
DEFAULT_NEM_METADATA = "data/raw/nem_facilities_metadata.csv"
DEFAULT_OUTPUT = "data/processed/facility_crosswalk.csv"
DEFAULT_OVERRIDES = "data/processed/facility_name_overrides.csv"
TARGET_YEAR = "2023-24"
FUZZY_CUTOFF = 88

LOGGER = logging.getLogger("step4.crosswalk")


def normalize_name(name: str | None) -> str:
    """Normalise facility names for matching."""
    if not name:
        return ""

    name = name.lower()
    # Replace punctuation with spaces
    name = re.sub(r"[^a-z0-9]+", " ", name)

    drop_tokens = {
        "ltd",
        "pty",
        "limited",
        "company",
        "co",
        "facility",
        "facilities",
        "power",
        "station",
        "stations",
        "plant",
        "farm",
        "project",
        "generator",
        "wind",
        "solar",
        "hydro",
        "gas",
        "biomass",
        "battery",
        "ps",
        "the",
        "pv",
        "farm",
    }

    tokens = [tok for tok in name.split() if tok and tok not in drop_tokens]
    return " ".join(tokens)


def load_overrides(path: Path) -> Dict[str, str]:
    """Load manual overrides mapping facility_code → NGER facility name."""
    if not path.exists():
        LOGGER.info("No overrides file found at %s (optional).", path)
        return {}

    df = pd.read_csv(path)
    if "facility_code" not in df.columns or "nger_name" not in df.columns:
        raise ValueError(
            f"Overrides file {path} must contain columns: facility_code, nger_name"
        )
    overrides = {
        str(row["facility_code"]).strip(): str(row["nger_name"]).strip()
        for _, row in df.iterrows()
        if pd.notna(row["facility_code"]) and pd.notna(row["nger_name"])
    }
    LOGGER.info("Loaded %d manual overrides.", len(overrides))
    return overrides


def load_nem_metadata(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path)
    if "facility_code" not in df.columns or "facility_name" not in df.columns:
        raise ValueError(
            f"Expected facility_code and facility_name columns in {path}"
        )
    return df


def _year_to_int(year: str | None) -> Optional[int]:
    if not year:
        return None
    try:
        return int(str(year).split("-")[0])
    except (ValueError, TypeError):
        return None


def load_nger_facilities(
    db_path: Path,
    year: Optional[str],
    min_year: Optional[str],
    max_year: Optional[str],
    latest_per_facility: bool,
) -> pd.DataFrame:
    con = duckdb.connect(str(db_path))

    base_conditions = ["type = 'F'", "grid = 'NEM'"]
    params: list = []

    min_year_int = _year_to_int(min_year)
    max_year_int = _year_to_int(max_year)
    target_year_int = _year_to_int(year)

    if latest_per_facility:
        if min_year_int is not None:
            base_conditions.append("CAST(substr(year, 1, 4) AS INT) >= ?")
            params.append(min_year_int)
        if max_year_int is not None:
            base_conditions.append("CAST(substr(year, 1, 4) AS INT) <= ?")
            params.append(max_year_int)
        elif target_year_int is not None:
            base_conditions.append("CAST(substr(year, 1, 4) AS INT) <= ?")
            params.append(target_year_int)

        base_where = " AND ".join(base_conditions)
        query = f"""
            WITH filtered AS (
                SELECT
                    facility_name,
                    primary_fuel,
                    scope1_tco2e,
                    emission_intensity_tco2e_mwh,
                    electricity_production_mwh,
                    type,
                    grid,
                    year,
                    ROW_NUMBER() OVER (
                        PARTITION BY facility_name
                        ORDER BY CAST(substr(year, 1, 4) AS INT) DESC
                    ) AS rn
                FROM nger_facility_year
                WHERE {base_where}
            )
            SELECT
                facility_name,
                primary_fuel,
                scope1_tco2e,
                emission_intensity_tco2e_mwh,
                electricity_production_mwh,
                type,
                grid,
                year
            FROM filtered
            WHERE rn = 1
        """
    else:
        if year:
            base_conditions.append("year = ?")
            params.append(year)
        if min_year_int is not None:
            base_conditions.append("CAST(substr(year, 1, 4) AS INT) >= ?")
            params.append(min_year_int)
        if max_year_int is not None:
            base_conditions.append("CAST(substr(year, 1, 4) AS INT) <= ?")
            params.append(max_year_int)
        base_where = " AND ".join(base_conditions)
        query = f"""
            SELECT
                facility_name,
                primary_fuel,
                scope1_tco2e,
                emission_intensity_tco2e_mwh,
                electricity_production_mwh,
                type,
                grid,
                year
            FROM nger_facility_year
            WHERE {base_where}
        """

    df = con.execute(query, params).fetchdf()
    if df.empty:
        LOGGER.warning(
            "No NGER facilities returned for year %s. Crosswalk will be sparse.",
            year if not latest_per_facility else f"{min_year or 'min'}-{max_year or year or 'max'}",
        )
    return df


def build_crosswalk(
    nem_meta: pd.DataFrame,
    nger_df: pd.DataFrame,
    overrides: Dict[str, str],
    fuzzy_cutoff: int,
) -> pd.DataFrame:
    nem_meta = nem_meta.copy()
    nger_df = nger_df.copy()

    nem_meta["name_norm"] = nem_meta["facility_name"].map(normalize_name)
    nger_df["name_norm"] = nger_df["facility_name"].map(normalize_name)

    exact_lookup: Dict[str, pd.Series] = {}
    # Keep the first occurrence per normalised name
    for _, row in nger_df.iterrows():
        norm = row["name_norm"]
        if norm and norm not in exact_lookup:
            exact_lookup[norm] = row

    choices_norm = list(nger_df["name_norm"])
    choices_raw = list(nger_df["facility_name"])

    output_rows = []
    matched_exact = matched_fuzzy = matched_override = matched_token_set = matched_partial = 0

    for _, row in nem_meta.iterrows():
        facility_code = str(row["facility_code"])
        override_name = overrides.get(facility_code)
        match_row: Optional[pd.Series] = None
        match_score: Optional[float] = None
        match_type = "none"

        if override_name:
            norm = normalize_name(override_name)
            match_row = exact_lookup.get(norm)
            # If override refers to raw name not normalised key, search manually
            if match_row is None:
                candidates = nger_df[nger_df["facility_name"].str.lower() == override_name.lower()]
                if not candidates.empty:
                    match_row = candidates.iloc[0]
            if match_row is not None:
                match_type = "override"
                matched_override += 1
            else:
                LOGGER.warning(
                    "Override for %s -> %s could not be resolved.", facility_code, override_name
                )

        if match_row is None:
            norm_name = row["name_norm"]
            if norm_name and norm_name in exact_lookup:
                match_row = exact_lookup[norm_name]
                match_type = "exact"
                matched_exact += 1

        if match_row is None and row["name_norm"]:
            result = process.extractOne(
                row["name_norm"],
                choices_norm,
                scorer=fuzz.token_sort_ratio,
                score_cutoff=fuzzy_cutoff,
            )
            if result:
                _, score, idx = result
                match_row = nger_df.iloc[idx]
                match_score = score
                match_type = "fuzzy"
                matched_fuzzy += 1

        # Token-set fallback catches subset names like "Appin" vs "Appin CSM Power Station"
        if match_row is None and row.get("facility_name"):
            result = process.extractOne(
                str(row["facility_name"]),
                choices_raw,
                scorer=fuzz.token_set_ratio,
                score_cutoff=max(90, fuzzy_cutoff),
            )
            if result:
                _, score, idx = result
                match_row = nger_df.iloc[idx]
                match_score = score
                match_type = "fuzzy_token_set"
                matched_token_set += 1

        # Partial ratio fallback for prefix matches e.g. "Tarong" vs "Tarong Power Station"
        if match_row is None and row.get("facility_name"):
            result = process.extractOne(
                str(row["facility_name"]),
                choices_raw,
                scorer=fuzz.partial_ratio,
                score_cutoff=92,
            )
            if result:
                _, score, idx = result
                match_row = nger_df.iloc[idx]
                match_score = score
                match_type = "fuzzy_partial"
                matched_partial += 1

        output_rows.append(
            {
                "facility_code": facility_code,
                "facility_name": row["facility_name"],
                "network_region": row.get("network_region"),
                "latitude": row.get("latitude"),
                "longitude": row.get("longitude"),
                "nger_facility_name": None if match_row is None else match_row["facility_name"],
                "primary_fuel": None if match_row is None else match_row["primary_fuel"],
                "scope1_tco2e": None if match_row is None else match_row["scope1_tco2e"],
                "emission_intensity_tco2e_mwh": (
                    None if match_row is None else match_row["emission_intensity_tco2e_mwh"]
                ),
                "electricity_production_mwh": (
                    None if match_row is None else match_row["electricity_production_mwh"]
                ),
                "nger_year": None if match_row is None else match_row.get("year"),
                "match_type": match_type,
                "match_score": match_score,
            }
        )

    df = pd.DataFrame(output_rows)
    LOGGER.info(
        "Crosswalk created: %d facilities (exact=%d, fuzzy=%d, token_set=%d, partial=%d, override=%d, unmatched=%d)",
        len(df),
        matched_exact,
        matched_fuzzy,
        matched_token_set,
        matched_partial,
        matched_override,
        (df["match_type"] == "none").sum(),
    )
    return df


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build facility crosswalk for Step 4 dashboard."
    )
    parser.add_argument("--duckdb", default=DEFAULT_DUCKDB, help="Path to Assignment 1 DuckDB file.")
    parser.add_argument("--nem-meta", default=DEFAULT_NEM_METADATA, help="Path to NEM facility metadata CSV.")
    parser.add_argument("--output", default=DEFAULT_OUTPUT, help="Output CSV path for the crosswalk.")
    parser.add_argument("--overrides", default=DEFAULT_OVERRIDES, help="Optional overrides CSV path.")
    parser.add_argument("--year", default=TARGET_YEAR, help="NGER reporting year to extract (default: 2023-24).")
    parser.add_argument("--cutoff", type=int, default=FUZZY_CUTOFF, help="Fuzzy match score cutoff (default: 88).")
    parser.add_argument(
        "--min-year",
        help="Earliest reporting year to include (inclusive, e.g. 2014-15).",
    )
    parser.add_argument(
        "--max-year",
        help="Latest reporting year to include (inclusive, e.g. 2023-24). Defaults to --year when using --latest-per-facility.",
    )
    parser.add_argument(
        "--latest-per-facility",
        action="store_true",
        help="Keep only the most recent available record per facility within the specified year range.",
    )
    parser.add_argument(
        "--include-unmatched",
        action="store_true",
        help="Include unmatched facilities in output (default behaviour).",
    )
    parser.add_argument(
        "--exclude-unmatched",
        action="store_true",
        help="Drop facilities without any match.",
    )
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="[%(levelname)s] %(message)s",
    )
    args = parse_args()

    duckdb_path = Path(args.duckdb)
    nem_path = Path(args.nem_meta)
    output_path = Path(args.output)
    overrides_path = Path(args.overrides)

    if not duckdb_path.exists():
        raise SystemExit(f"DuckDB file not found: {duckdb_path}")
    if not nem_path.exists():
        raise SystemExit(f"NEM metadata file not found: {nem_path}")

    overrides = load_overrides(overrides_path)
    nem_df = load_nem_metadata(nem_path)
    nger_df = load_nger_facilities(
        duckdb_path,
        year=args.year,
        min_year=args.min_year,
        max_year=args.max_year,
        latest_per_facility=args.latest_per_facility,
    )

    if nger_df.empty:
        LOGGER.warning("NGER dataset is empty; crosswalk will not enrich facilities.")

    crosswalk = build_crosswalk(
        nem_meta=nem_df,
        nger_df=nger_df,
        overrides=overrides,
        fuzzy_cutoff=args.cutoff,
    )

    if args.exclude_unmatched:
        before = len(crosswalk)
        crosswalk = crosswalk[crosswalk["match_type"] != "none"].reset_index(drop=True)
        LOGGER.info("Excluded unmatched facilities: %d → %d rows.", before, len(crosswalk))

    output_path.parent.mkdir(parents=True, exist_ok=True)
    crosswalk.to_csv(output_path, index=False)
    LOGGER.info("Crosswalk written to %s", output_path)


if __name__ == "__main__":
    main()
