"""App utilities — simplified stubs."""

import os
from pathlib import Path


def get_user_cache_directory() -> str:
    """Return the user cache directory path."""
    cache_dir = os.environ.get(
        "DATA_CACHE_DIR",
        str(Path.home() / ".cache" / "data_provider"),
    )
    Path(cache_dir).mkdir(parents=True, exist_ok=True)
    return cache_dir
