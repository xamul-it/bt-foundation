import importlib.util
import json
import os
import subprocess
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("market_day", ROOT / "scripts/scheduled/market_day.py")
market = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(market)


def test_holiday_between_sessions_and_incomplete_cache(tmp_path):
    path = tmp_path / "calendar.json"
    days = {
        "2026-12-24": {"open": "09:30:00", "close": "13:00:00"},
        "2026-12-28": {"open": "2026-12-28T09:30:00", "close": "2026-12-28T16:00:00"},
    }
    path.write_text(json.dumps({"version": 1, "months": {"2026-12": {"days": days}}}))
    for day in (24, 28):
        assert market.is_session(path, date(2026, 12, day))
    assert not market.is_session(path, date(2026, 12, 25))
    with pytest.raises(ValueError):
        market.is_session(path, date(2026, 12, 29))
    with pytest.raises(KeyError):
        market.is_session(path, date(2027, 1, 1))


@pytest.mark.parametrize("phase", ["entry", "exit", "exit-fallback"])
@pytest.mark.parametrize("result", ["market_closed", "open", "error"])
def test_dispatch_with_inert_handler(tmp_path, phase, result):
    subprocess.run(["git", "init", "-q", tmp_path], check=True)
    subprocess.run(["git", "-C", tmp_path, "-c", "user.name=Test", "-c", "user.email=test@example.org",
                    "commit", "-q", "--allow-empty", "-m", "fixture"], check=True)
    (tmp_path / "test.env").write_text(
        f"ROLE=test\nTRADING_MODE=paper\nCODE_ROOT={tmp_path}\n"
        f"ACCOUNT_ENV={tmp_path}/account\nSTRATEGY_CONFIG=strategy\n")
    (tmp_path / "account").touch()
    (tmp_path / "strategy").write_text(
        "ENTRY_HANDLER=test\nEXIT_HANDLER=test\nEXIT_FALLBACK_HANDLER=test\n")
    for name, script in [
        ("bt-core/.venv/bin/python", 'if [ "$RESULT" = error ]; then exit 1; fi\necho "$RESULT"'),
        ("scripts/scheduled/handlers/test.sh", 'touch "$CODE_ROOT/called"'),
    ]:
        path = tmp_path / name
        path.parent.mkdir(parents=True)
        path.write_text("#!/bin/bash\n" + script)
        path.chmod(0o700)
    job = subprocess.run(["bash", ROOT / "scripts/scheduled-job.sh", "test", phase],
                         env=dict(os.environ, BT_SCHEDULED_CONFIG_DIR=str(tmp_path),
                                  BT_SCHEDULED_STATE_DIR=str(tmp_path), RESULT=result))
    assert (job.returncode == 0) == (result != "error")
    assert (tmp_path / "called").exists() == (result == "open")
