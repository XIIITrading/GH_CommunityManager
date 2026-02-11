"""
YAML config loader with ${ENV_VAR} resolution.
Loads all config files from config/ directory and resolves environment variable
references. Supports Notion integration configuration from environment.
"""
import os
import re
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv

from utils.logger import get_logger

log = get_logger(__name__)

_ENV_VAR_PATTERN = re.compile(r"\$\{([^}]+)\}")


def resolve_env_vars(value: Any) -> Any:
    """Recursively resolve ${ENV_VAR} references in a data structure."""
    if isinstance(value, str):
        def _replace(match):
            var_name = match.group(1)
            env_val = os.environ.get(var_name)
            if env_val is None:
                raise ValueError(
                    f"Environment variable '{var_name}' is referenced in config "
                    f"but not set. Add it to your .env file or Railway environment."
                )
            return env_val
        return _ENV_VAR_PATTERN.sub(_replace, value)
    elif isinstance(value, dict):
        return {k: resolve_env_vars(v) for k, v in value.items()}
    elif isinstance(value, list):
        return [resolve_env_vars(item) for item in value]
    return value


def load_config(config_dir: str = "config") -> dict:
    """
    Load all YAML files from config_dir, resolve env vars, return merged dict.

    Returns:
        {
            "settings": { ... },
            "schedules": { ... },
            "channels": { ... },
            "personas": { ... },
            "notion": { "enabled": bool, "api_key": str, ... },
        }
    """
    load_dotenv()

    config_path = Path(config_dir)
    if not config_path.is_dir():
        raise FileNotFoundError(f"Config directory not found: {config_path.resolve()}")

    config = {}
    yaml_files = ["settings.yaml", "schedules.yaml", "channels.yaml", "personas.yaml"]

    for filename in yaml_files:
        filepath = config_path / filename
        if not filepath.exists():
            log.warning("config_file_missing", file=filename)
            continue

        with open(filepath, "r", encoding="utf-8") as f:
            raw = yaml.safe_load(f) or {}

        key = filename.replace(".yaml", "")
        config[key] = resolve_env_vars(raw)
        log.info("config_loaded", file=filename)

    # Load Notion configuration from environment variables
    notion_enabled = config.get("settings", {}).get("notion", {}).get("enabled", False)
    notion_api_key = os.environ.get("NOTION_API_KEY")
    notion_db_schedules = os.environ.get("NOTION_DB_SCHEDULES")
    notion_db_post_queue = os.environ.get("NOTION_DB_POST_QUEUE")

    config["notion"] = {
        "enabled": notion_enabled and bool(notion_api_key),
        "api_key": notion_api_key,
        "db_schedules": notion_db_schedules,
        "db_post_queue": notion_db_post_queue,
        "poll_schedules_interval": config.get("settings", {}).get("notion", {}).get("poll_schedules_interval", 300),
        "poll_queue_interval": config.get("settings", {}).get("notion", {}).get("poll_queue_interval", 30),
        "recovery_interval": config.get("settings", {}).get("notion", {}).get("recovery_interval", 600),
    }

    log.info("config_complete",
             notion_enabled=config["notion"]["enabled"],
             sections=list(config.keys()))

    return config
