import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
for p in (ROOT / "integrations", ROOT / "integrations" / "weather_sync", ROOT / "integrations" / "data_quality"):
    sys.path.insert(0, str(p))
