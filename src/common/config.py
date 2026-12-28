"""
src/common/config.py
--------------------
12-Factor YAML + Environment Variable configuration loader.
Supports `${VAR:-default}` interpolation so YAML files never hold hardcoded secrets.
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

import yaml

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIGS_DIR = PROJECT_ROOT / "configs"

_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-(.*?))?\}")


def _interpolate(value: Any) -> Any:
    if isinstance(value, str):

        def _replace(match: re.Match[str]) -> str:
            var_name = match.group(1)
            default_val = match.group(2) if match.group(2) is not None else ""
            return os.getenv(var_name, default_val)

        return _ENV_PATTERN.sub(_replace, value)
    if isinstance(value, dict):
        return {k: _interpolate(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_interpolate(item) for item in value]
    return value


def load_yaml_config(filename: str) -> dict[str, Any]:
    path = CONFIGS_DIR / filename
    if not path.exists():
        raise FileNotFoundError(f"Configuration file not found: {path}")
    with path.open("r", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh) or {}
    return _interpolate(raw)


def load_lakehouse_config() -> dict[str, Any]:
    return load_yaml_config("lakehouse_config.yaml").get("lakehouse", {})


def load_spark_config() -> dict[str, Any]:
    return load_yaml_config("spark_config.yaml").get("spark", {})


def load_ml_config() -> dict[str, Any]:
    return load_yaml_config("ml_config.yaml").get("ml", {})
