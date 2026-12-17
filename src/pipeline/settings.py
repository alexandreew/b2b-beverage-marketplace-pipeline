"""Caminhos das camadas, lidos do ambiente.

Local, apontam para pastas montadas no contêiner; na nuvem, para URIs `abfss://`.
O código das camadas usa só estas funções, então trocar de ambiente é trocar variáveis.
"""

import os


def lake_root() -> str:
    return os.environ.get("LAKE_ROOT", "data").rstrip("/")


def layer_path(layer: str, *parts: str) -> str:
    """Caminho de uma camada (`raw`, `bronze`, `silver`, `gold`) e, opcionalmente, de uma tabela."""
    env = os.environ.get(f"{layer.upper()}_PATH")
    base = env.rstrip("/") if env else f"{lake_root()}/{layer}"
    return "/".join([base, *parts])
