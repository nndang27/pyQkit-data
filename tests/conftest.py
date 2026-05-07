from __future__ import annotations

import sys
from pathlib import Path

# Ensure `data_service/` is on sys.path so tests can import `bus`, `producer`, `consumer`, `source`.
DATA_SERVICE_DIR = Path(__file__).resolve().parents[1]
if str(DATA_SERVICE_DIR) not in sys.path:
    sys.path.insert(0, str(DATA_SERVICE_DIR))

