"""
config_loader.py
================
Loads and validates pipeline configuration from a YAML file.

Responsibilities:
  - Parse the YAML configuration file.
  - Provide sensible defaults for optional fields.
  - Validate that all required fields are present.
"""

import os
import yaml


# Path to the default configuration file (same directory as this script)
_DEFAULT_CONFIG_PATH = os.path.join(os.path.dirname(__file__), "config.yaml")


def load_config(config_path: str = None) -> dict:
    """
    Load pipeline configuration from a YAML file.

    Parameters
    ----------
    config_path : str, optional
        Absolute or relative path to the YAML config file.
        Defaults to ``config.yaml`` in the same directory as this module.

    Returns
    -------
    dict
        A validated configuration dictionary with the following top-level keys:
        ``sql``, ``nosql``, ``pipeline``, ``checkpoint``, ``logging``.

    Raises
    ------
    FileNotFoundError
        If the configuration file does not exist.
    ValueError
        If any required configuration key is missing.
    """
    path = config_path or _DEFAULT_CONFIG_PATH

    if not os.path.isfile(path):
        raise FileNotFoundError(f"Configuration file not found: {path}")

    with open(path, "r", encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh)

    if cfg is None:
        raise ValueError("Configuration file is empty.")

    # ---- Apply defaults for optional fields ----
    pipeline = cfg.setdefault("pipeline", {})
    pipeline.setdefault("batch_size", 500)
    pipeline.setdefault("thread_count", 4)
    pipeline.setdefault("retry_count", 5)
    pipeline.setdefault("retry_backoff_base", 2)
    pipeline.setdefault("retry_backoff_max", 60)

    checkpoint = cfg.setdefault("checkpoint", {})
    checkpoint.setdefault("file", "checkpoint.json")

    logging_cfg = cfg.setdefault("logging", {})
    logging_cfg.setdefault("level", "INFO")
    logging_cfg.setdefault("file", "pipeline.log")

    # ---- Validate required fields ----
    _validate_required(cfg)

    return cfg


def _validate_required(cfg: dict):
    """Ensure that all mandatory configuration keys are present."""
    required_keys = {
        "sql": ["host", "port", "dbname", "user", "password", "table", "order_column"],
        "nosql": ["host", "port", "database", "collection"],
    }

    for section, keys in required_keys.items():
        if section not in cfg:
            raise ValueError(f"Missing required config section: '{section}'")
        for key in keys:
            if key not in cfg[section]:
                raise ValueError(
                    f"Missing required config key: '{section}.{key}'"
                )
