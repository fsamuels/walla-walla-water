"""Runtime configuration, read from environment variables with local-dev defaults."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Streamflow gauges in the Walla Walla basin. Kept in sync with
# transform/seeds/monitoring_locations.csv, which carries the descriptive metadata.
DEFAULT_SITES = (
    "USGS-14017000",  # Touchet River at Bolles, WA
    "USGS-14018500",  # Walla Walla River near Touchet, WA
    "USGS-14013000",  # Mill Creek near Walla Walla, WA
)

PARAM_DISCHARGE_CFS = "00060"
STAT_DAILY_MEAN = "00003"


@dataclass(frozen=True)
class Settings:
    data_dir: Path = field(
        default_factory=lambda: Path(os.getenv("WW_DATA_DIR", PROJECT_ROOT / "data"))
    )
    usgs_base_url: str = os.getenv(
        "USGS_OGC_BASE_URL", "https://api.waterdata.usgs.gov/ogcapi/v0"
    )
    usgs_api_key: str | None = os.getenv("USGS_API_KEY") or None
    # First day pulled on an empty warehouse: start of water year 2016.
    backfill_start: str = os.getenv("WW_BACKFILL_START", "2015-10-01")
    sites: tuple[str, ...] = tuple(
        s.strip() for s in os.getenv("WW_SITES", ",".join(DEFAULT_SITES)).split(",") if s.strip()
    )

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def duckdb_path(self) -> Path:
        return Path(os.getenv("WW_DUCKDB_PATH", self.data_dir / "warehouse.duckdb"))


def get_settings() -> Settings:
    return Settings()
