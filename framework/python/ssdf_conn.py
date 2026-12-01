"""Default connection for an ssdf installation.

Reads ssdf.toml ([connection] dbname/host/port/user) next to the scripts.
Resolution order: CLI flags > ssdf.toml > libpq environment/defaults
(PGDATABASE, PGSERVICE, ... — libpq resolves whatever is omitted).
"""

import tomllib
from pathlib import Path

_KEYS = ("dbname", "host", "port", "user")


def load_conninfo(args):
    conninfo = {}
    cfg = Path(__file__).resolve().parent / "ssdf.toml"
    if cfg.exists():
        with cfg.open("rb") as f:
            connection = tomllib.load(f).get("connection", {})
        conninfo.update({k: connection[k] for k in _KEYS if k in connection})
    conninfo.update({k: getattr(args, k) for k in _KEYS if getattr(args, k, None) is not None})
    return conninfo
