"""Loads the service entrypoints as importable modules.

The services are deployed as standalone Dockerized scripts (no package
structure), so tests import them directly from their file paths rather than
via a normal package import, and give each a distinct sys.modules name to
avoid colliding with the ``main`` module Python itself uses for scripts.
"""

from __future__ import annotations

import importlib.util
import os
import sys
from pathlib import Path
from types import ModuleType

REPO_ROOT = Path(__file__).resolve().parent.parent

# Secrets have no defaults (common/settings.py fails closed), and every
# service reads its settings at import, so provide test values up front.
os.environ.setdefault("INFLUX_TOKEN", "test-influx-token")
os.environ.setdefault("API_KEY", "test-api-key")

# Every service imports the shared ``common`` package. In containers it sits
# next to the entrypoint in /srv; here, the repo root provides it.
sys.path.insert(0, str(REPO_ROOT))
# The daemon's engine package sits next to its entrypoint (as in /srv).
sys.path.insert(0, str(REPO_ROOT / "daemon"))
# Likewise the dashboard's API client sits next to ui.py.
sys.path.insert(0, str(REPO_ROOT / "app"))


def _load(module_name: str, file_path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(module_name, file_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


streamer_main = _load("streamer_main", REPO_ROOT / "streamer" / "main.py")
predictor = _load("predictor", REPO_ROOT / "daemon" / "predictor.py")

# api/main.py imports its sibling api/schemas.py as a top-level module (the
# same flat-script layout uvicorn runs in-container, cwd=/srv). Put api/ on
# sys.path so that import resolves here too.
sys.path.insert(0, str(REPO_ROOT / "api"))
api_main = _load("api_main", REPO_ROOT / "api" / "main.py")
