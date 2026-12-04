"""Command-line entry point: `uv run ww-water ingest`."""

from __future__ import annotations

import argparse
import logging

from ww_water.config import get_settings
from ww_water.ingest import run_ingest


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="ww-water")
    sub = parser.add_subparsers(dest="cmd", required=True)
    ing = sub.add_parser("ingest", help="Pull USGS daily streamflow into the raw layer")
    ing.add_argument(
        "--fake",
        action="store_true",
        help="Use the built-in fake USGS server (synthetic data, for CI and offline dev)",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.cmd == "ingest":
        settings = get_settings()
        client = None
        if args.fake:
            from ww_water.fake_usgs import FakeUSGS
            from ww_water.usgs import USGSClient

            client = USGSClient(settings.usgs_base_url, transport=FakeUSGS().transport())
        for r in run_ingest(settings, client):
            print(f"{r.monitoring_location_id}: {r.mode} {r.window} -> {r.rows} rows, {r.pages} pages")


if __name__ == "__main__":
    main()
