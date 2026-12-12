"""Read registered downloader tuning as literal data for the Bash runner."""
from pathlib import Path
import re
import sys

from downloader.common import load_env_file


def settings(root: Path) -> dict[str, str]:
    # Include options used by the entry point even when the example omits their defaults.
    runner = root / "scripts/run_registered_data_refresh.sh"
    daily = root / "downloader/run_daily_all_markets.sh"
    names = set()
    for script in (runner, daily):
        names.update(re.findall(r"\$\{([A-Z][A-Z0-9_]*)[:-]", script.read_text(encoding="utf-8")))
    names.difference_update({"PATH", "HOME", "PYTHON_BIN", "BASH_SOURCE", "APCA_API_KEY_ID", "APCA_API_SECRET_KEY"})
    values = {}
    load_env_file(root / ".env", allowed_names=names, environment=values)
    return values


if __name__ == "__main__":
    for name, value in settings(Path(__file__).resolve().parents[1]).items():
        sys.stdout.buffer.write(f"{name}={value}\0".encode())
