"""Generator settings. Defaults produce the full-size dataset (about 1.5M orders)."""

from dataclasses import dataclass
from datetime import date
from pathlib import Path


@dataclass(frozen=True)
class GeneratorConfig:
    start: date = date(2024, 12, 1)
    end: date = date(2026, 11, 30)
    retailers: int = 12_000
    seed: int = 42
    output_dir: Path = Path("data/raw")
    # Share of rows that receive an injected data-quality error.
    dirty_rate: float = 0.005
    # Days simulated before `start` so stock levels and demand estimates settle.
    warmup_days: int = 30

    def __post_init__(self) -> None:
        if self.end < self.start:
            raise ValueError("end must not be before start")
        if self.retailers < 1:
            raise ValueError("retailers must be at least 1")
        if not 0 <= self.dirty_rate < 1:
            raise ValueError("dirty_rate must be in [0, 1)")
