"""Command line: `uv run python -m generator --help`."""

from __future__ import annotations

import argparse
import shutil
import time
from datetime import date
from pathlib import Path

from generator.config import GeneratorConfig
from generator.simulation import Simulation


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    defaults = GeneratorConfig()
    parser = argparse.ArgumentParser(
        prog="generator", description="Generate the synthetic Raw layer of the marketplace.")
    parser.add_argument("--start", type=date.fromisoformat, default=defaults.start)
    parser.add_argument("--end", type=date.fromisoformat, default=defaults.end)
    parser.add_argument("--retailers", type=int, default=defaults.retailers)
    parser.add_argument("--seed", type=int, default=defaults.seed)
    parser.add_argument("--dirty-rate", type=float, default=defaults.dirty_rate)
    parser.add_argument("--output-dir", type=Path, default=defaults.output_dir)
    parser.add_argument("--clean", action="store_true",
                        help="delete the output directory before generating")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    config = GeneratorConfig(start=args.start, end=args.end, retailers=args.retailers,
                             seed=args.seed, dirty_rate=args.dirty_rate,
                             output_dir=args.output_dir)
    if args.clean and config.output_dir.exists():
        shutil.rmtree(config.output_dir)
    began = time.perf_counter()
    counts = Simulation(config).run()
    print(f"Done in {time.perf_counter() - began:.0f}s. Rows written:")
    for entity, total in sorted(counts.items()):
        print(f"  {entity:<22}{total:>12,}")


if __name__ == "__main__":
    main()
