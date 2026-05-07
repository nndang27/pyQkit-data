"""Platform directory constants."""

from pathlib import Path

HOME_DIRECTORY = Path.home()
PLATFORM_DIRECTORY = Path(HOME_DIRECTORY, ".data_provider")
USER_SETTINGS_PATH = Path(PLATFORM_DIRECTORY, "user_settings.json")
SYSTEM_SETTINGS_PATH = Path(PLATFORM_DIRECTORY, "system_settings.json")
