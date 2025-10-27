"""
STEP 4.2: Shared state and enrichment helpers for the Step 4 dashboard.

This module provides:
    - FacilityEnricher: merges incoming MQTT payloads with crosswalk metadata.
    - FacilityStateStore: thread-safe cache that maintains the latest reading per
      facility plus a scrolling window of recent updates.
"""

from __future__ import annotations

import datetime as dt
import threading
from collections import deque
from dataclasses import dataclass
from typing import Deque, Dict, Optional

import pandas as pd


@dataclass
class EnrichedFacilityRecord:
    facility_code: str
    facility_name: str
    display_name: str
    network_region: Optional[str]
    latitude: Optional[float]
    longitude: Optional[float]
    primary_fuel: Optional[str]
    power_mw: Optional[float]
    emissions_tonnes: Optional[float]
    timestamp: dt.datetime
    match_type: Optional[str]
    emission_intensity: Optional[float]
    metadata_year: Optional[str]

    def to_dict(self) -> Dict[str, object]:
        return {
            "facility_code": self.facility_code,
            "facility_name": self.facility_name,
            "display_name": self.display_name,
            "network_region": self.network_region,
            "latitude": self.latitude,
            "longitude": self.longitude,
            "primary_fuel": self.primary_fuel,
            "power_mw": self.power_mw,
            "emissions_tonnes": self.emissions_tonnes,
            "timestamp": self.timestamp,
            "match_type": self.match_type,
            "emission_intensity": self.emission_intensity,
            "metadata_year": self.metadata_year,
        }


class FacilityEnricher:
    """Augment MQTT payloads with metadata from the crosswalk."""

    def __init__(self, crosswalk: pd.DataFrame):
        df = crosswalk.copy()
        df["facility_code"] = df["facility_code"].astype(str).str.upper()
        df = df.set_index("facility_code")
        self._crosswalk = df

    def enrich(self, payload: Dict[str, object]) -> Optional[EnrichedFacilityRecord]:
        facility = payload.get("facility") or {}
        facility_code = str(facility.get("code") or "").upper()
        if not facility_code:
            return None

        crosswalk_row = self._crosswalk.loc[facility_code] if facility_code in self._crosswalk.index else None
        match_type = crosswalk_row["match_type"] if crosswalk_row is not None and "match_type" in crosswalk_row else None

        latitude = _coalesce(
            facility.get("latitude"),
            None if crosswalk_row is None else crosswalk_row.get("latitude"),
        )
        longitude = _coalesce(
            facility.get("longitude"),
            None if crosswalk_row is None else crosswalk_row.get("longitude"),
        )

        timestamp = payload.get("timestamp")
        timestamp_parsed = _parse_datetime(timestamp)
        power = _to_float(payload.get("power"), "megawatts")
        emissions = _to_float(payload.get("emissions"), "tonnes")

        primary_fuel = None
        emission_intensity = None
        metadata_year = None
        if crosswalk_row is not None:
            primary_fuel = crosswalk_row.get("primary_fuel")
            emission_intensity = crosswalk_row.get("emission_intensity_tco2e_mwh")
            metadata_year = crosswalk_row.get("nger_year")

        base_name = str(
            facility.get("name")
            or (crosswalk_row.get("facility_name") if crosswalk_row is not None else facility_code)
        )
        metadata_year_clean = _clean_string(metadata_year)
        display_name = base_name
        if metadata_year_clean:
            display_name = f"{base_name} ({metadata_year_clean} data)"

        return EnrichedFacilityRecord(
            facility_code=facility_code,
            facility_name=base_name,
            display_name=display_name,
            network_region=str(facility.get("network_region") or crosswalk_row.get("network_region") if crosswalk_row is not None else None),
            latitude=latitude,
            longitude=longitude,
            primary_fuel=_clean_string(primary_fuel) or "Unknown",
            power_mw=power,
            emissions_tonnes=emissions,
            timestamp=timestamp_parsed or dt.datetime.utcnow(),
            match_type=match_type,
            emission_intensity=_safe_float(emission_intensity),
            metadata_year=metadata_year_clean,
        )


class FacilityStateStore:
    """Thread-safe store for latest facility readings."""

    def __init__(self, max_recent: int = 1000):
        self._latest: Dict[str, Dict[str, object]] = {}
        self._recent: Deque[Dict[str, object]] = deque(maxlen=max_recent)
        self._lock = threading.Lock()
        self._message_count = 0
        self._last_update: Optional[dt.datetime] = None

    def integrate(self, record: EnrichedFacilityRecord) -> None:
        data = record.to_dict()
        with self._lock:
            self._latest[record.facility_code] = data
            self._recent.appendleft(data)
            self._message_count += 1
            self._last_update = record.timestamp

    def snapshot(self) -> pd.DataFrame:
        with self._lock:
            if not self._latest:
                return pd.DataFrame(
                    columns=[
                        "facility_code",
                        "facility_name",
                        "display_name",
                        "network_region",
                        "latitude",
                        "longitude",
                        "primary_fuel",
                        "power_mw",
                        "emissions_tonnes",
                        "timestamp",
                        "match_type",
                        "emission_intensity",
                        "metadata_year",
                    ]
                )
            return pd.DataFrame(self._latest.values()).copy()

    def recent_updates(self, limit: int = 20) -> pd.DataFrame:
        with self._lock:
            items = list(self._recent)[:limit]
        if not items:
            return pd.DataFrame(columns=["facility_code", "facility_name", "display_name", "timestamp", "power_mw", "emissions_tonnes", "metadata_year"])
        return pd.DataFrame(items)

    @property
    def message_count(self) -> int:
        with self._lock:
            return self._message_count

    @property
    def last_update(self) -> Optional[dt.datetime]:
        with self._lock:
            return self._last_update


def _coalesce(*values):
    for value in values:
        if value is None:
            continue
        try:
            if pd.isna(value):
                continue
        except TypeError:
            pass
        return _safe_float(value)
    return None


def _parse_datetime(value) -> Optional[dt.datetime]:
    if not value:
        return None
    if isinstance(value, dt.datetime):
        return value
    try:
        return pd.to_datetime(value, utc=True).to_pydatetime()
    except (ValueError, TypeError):
        return None


def _to_float(section, key: str) -> Optional[float]:
    if isinstance(section, dict):
        value = section.get(key)
    else:
        value = section
    return _safe_float(value)


def _safe_float(value) -> Optional[float]:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _clean_string(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    value = str(value).strip()
    return value if value else None
