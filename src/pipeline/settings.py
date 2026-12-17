"""Layer paths, read from the environment.

Locally they point to folders mounted in the container; in the cloud, to `abfss://` URIs.
Layer code only uses these functions, so switching environments means changing variables.
"""

import os


def lake_root() -> str:
    return os.environ.get("LAKE_ROOT", "data").rstrip("/")


def layer_path(layer: str, *parts: str) -> str:
    """Path of a layer (`raw`, `bronze`, `silver`, `gold`) and, optionally, of a table."""
    env = os.environ.get(f"{layer.upper()}_PATH")
    base = env.rstrip("/") if env else f"{lake_root()}/{layer}"
    return "/".join([base, *parts])
