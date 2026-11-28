import sys
from pathlib import Path

SERVICES = Path(__file__).resolve().parent.parent / "services"
for sub in ("common", "inference", "gateway", "worker"):
    sys.path.insert(0, str(SERVICES / sub))
