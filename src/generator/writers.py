"""Write Raw files the way each source system would deliver them.

- ERP (master data, orders, order items, promotions): CSV with header.
- Logistics, finance and warehouse systems: JSON Lines, one record per line.

Daily files are named `<entity>_<YYYYMMDD>.<ext>` under `<system>/<entity>/`.
"""

from __future__ import annotations

import csv
import json
from datetime import date
from pathlib import Path

# entity -> (source system, format)
ENTITIES = {
    "distribution_centers": ("erp", "csv"),
    "suppliers": ("erp", "csv"),
    "products": ("erp", "csv"),
    "retailers": ("erp", "csv"),
    "promotions": ("erp", "csv"),
    "orders": ("erp", "csv"),
    "order_items": ("erp", "csv"),
    "deliveries": ("logistics", "jsonl"),
    "payments": ("finance", "jsonl"),
    "inventory_snapshots": ("warehouse", "jsonl"),
    "fulfillment_events": ("warehouse", "jsonl"),
}


class RawWriter:
    def __init__(self, root: Path) -> None:
        self.root = root

    def path_for(self, entity: str, day: date | None = None) -> Path:
        system, fmt = ENTITIES[entity]
        suffix = f"_{day:%Y%m%d}" if day else ""
        return self.root / system / entity / f"{entity}{suffix}.{fmt}"

    def write(self, entity: str, rows: list[dict], day: date | None = None) -> Path | None:
        if not rows:
            return None
        path = self.path_for(entity, day)
        path.parent.mkdir(parents=True, exist_ok=True)
        _, fmt = ENTITIES[entity]
        if fmt == "csv":
            # Header from the union of keys, in first-seen order, so a dirty row with a
            # missing value still lines up with the others.
            fields = list(dict.fromkeys(k for row in rows for k in row))
            with path.open("w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=fields)
                writer.writeheader()
                writer.writerows(rows)
        else:
            with path.open("w", encoding="utf-8") as f:
                for row in rows:
                    f.write(json.dumps(row, ensure_ascii=False, default=str))
                    f.write("\n")
        return path
