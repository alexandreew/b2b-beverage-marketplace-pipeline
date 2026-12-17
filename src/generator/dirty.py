"""Inject realistic data-quality errors into Raw rows, so the Silver layer has real work.

Every error type here is something the Silver layer must detect and flag:
duplicated records, negative quantities, inconsistent state codes, missing values,
wrong types and mixed timestamp formats.
"""

from __future__ import annotations

import random
from datetime import datetime

STATE_VARIANTS = {
    "SP": ["sp", " SP", "Sao Paulo", "S.P."],
    "RJ": ["rj", "Rio de Janeiro", "RJ "],
    "MG": ["mg", "Minas Gerais"],
    "PR": ["pr", "Parana"],
    "SC": ["sc", "Santa Catarina"],
    "RS": ["rs", "Rio Grande do Sul"],
    "BA": ["ba", "Bahia"],
    "PE": ["pe", "Pernambuco"],
    "CE": ["ce", "Ceara"],
    "GO": ["go", "Goias"],
    "DF": ["df", "Distrito Federal"],
    "PA": ["pa", "Para"],
    "AM": ["am", "Amazonas"],
    "ES": ["es", "Espirito Santo"],
}


class Dirtier:
    def __init__(self, rng: random.Random, rate: float) -> None:
        self.rng = rng
        self.rate = rate

    def hit(self, factor: float = 1.0) -> bool:
        return self.rate > 0 and self.rng.random() < self.rate * factor

    def duplicate(self, rows: list[dict], factor: float = 1.0) -> list[dict]:
        """Append exact copies of some rows (the same record delivered twice)."""
        extra = [dict(r) for r in rows if self.hit(factor)]
        return rows + extra

    def state(self, value: str) -> str:
        if self.hit(4) and value in STATE_VARIANTS:
            return self.rng.choice(STATE_VARIANTS[value])
        return value

    def blank(self, row: dict, keys: tuple[str, ...], factor: float = 1.0) -> dict:
        for key in keys:
            if self.hit(factor):
                row[key] = None
        return row

    def negative(self, value: int) -> int:
        return -value if self.hit(0.4) else value

    def amount(self, value: float) -> float | str:
        """Sometimes the finance system sends money as a Brazilian-formatted string."""
        if self.hit(0.4):
            return f"{value:.2f}".replace(".", ",")
        return round(value, 2)

    def timestamp(self, value: datetime | None) -> str | None:
        if value is None:
            return None
        if self.hit(0.6):
            return value.strftime("%d/%m/%Y %H:%M")
        return value.isoformat(timespec="seconds")
