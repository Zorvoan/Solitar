import os
import sys
import tempfile
from pathlib import Path

if getattr(sys, "frozen", False):
    BASE_DIR = Path(sys.executable).resolve().parent
else:
    BASE_DIR = Path(__file__).resolve().parent


def _writable_dir() -> Path:
    """Next to the exe if possible, else LOCALAPPDATA, else temp."""
    candidates: list[Path] = [BASE_DIR]
    lad = os.environ.get("LOCALAPPDATA")
    if lad:
        candidates.append(Path(lad) / "Soliter")
    candidates.append(Path(tempfile.gettempdir()) / "Soliter")

    for d in candidates:
        try:
            d.mkdir(parents=True, exist_ok=True)
            probe = d / f".probe-{os.getpid()}"
            probe.write_text("", encoding="utf-8")
            probe.unlink()
            return d
        except OSError:
            continue
    return Path(tempfile.gettempdir())


DATA_DIR = _writable_dir()
txt_file_path = DATA_DIR / "log.txt"