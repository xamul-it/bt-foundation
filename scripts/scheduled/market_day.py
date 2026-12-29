"""Gate scheduled phases on the local job date (including the 01:01 exit)."""
import json
import os
import sys
from datetime import date, datetime, time, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "bt-core"))
from config_paths import resolve_market_calendar_path


def is_session(path, day):
    cache = json.loads(path.read_text())
    months = cache["months"]
    days = months[day.strftime("%Y-%m")]["days"]
    if cache["version"] != 1 or not isinstance(days, dict) or not days:
        raise ValueError("invalid or empty calendar month")

    def valid_session(candidate):
        key = candidate.isoformat()
        sessions = months.get(key[:7], {}).get("days", {})
        if key not in sessions:
            return False
        session = sessions[key]

        def timestamp(value):
            try:
                return datetime.fromisoformat(value)
            except ValueError:
                return datetime.combine(candidate, time.fromisoformat(value))

        start, end = timestamp(session["open"]), timestamp(session["close"])
        if start.date() != candidate or end.date() != candidate or start >= end:
            raise ValueError(f"invalid session {key}")
        return True

    if valid_session(day):
        return True
    # A truncated cache at either edge cannot establish a closure.
    for direction in (-1, 1):
        if not any(valid_session(day + timedelta(days=direction * n)) for n in range(1, 8)):
            raise ValueError(f"insufficient calendar coverage around {day}")
    return False


def record_closed(profile, day, path):
    import watchtower_runtime as wr

    repo = wr.WatchtowerRepository()
    reasons = [{"code": "market_closed", "label": "Mercato chiuso"}]
    payload = {"origin": "scheduled_calendar", "calendar": str(path), "date": day.isoformat()}
    # All three phases may reach this branch. Never overwrite a strategy receipt.
    with repo.connect() as conn:
        with conn.cursor() as cur:
            for source in ("backtest", "alpaca"):
                cur.execute("""
                    INSERT INTO scheduled_entry_decisions
                        (profile, trading_date, source, run_status, outcome, reasons, orders, payload)
                    VALUES (%s, %s, %s, 'completed', 'no_orders', %s::jsonb, '[]', %s::jsonb)
                    ON CONFLICT (profile, trading_date, source) DO NOTHING
                """, (profile, day, source, json.dumps(reasons), json.dumps(payload)))
            cur.execute("""
                SELECT count(*) FROM scheduled_entry_decisions
                WHERE profile=%s AND trading_date=%s AND source IN ('alpaca','backtest')
                  AND run_status='completed' AND outcome='no_orders' AND orders='[]'::jsonb
                  AND reasons=%s::jsonb AND error IS NULL
            """, (profile, day, json.dumps(reasons)))
            if cur.fetchone()[0] != 2:
                raise RuntimeError("market_closed conflicts with existing decisions")
        conn.commit()
    result = repo.reconcile_scheduled_entry_decisions(profile, day)
    if result["status"] != "matched":
        raise RuntimeError(f"market_closed reconciliation: {result['status']}")


def main():
    day = date.today()
    path = resolve_market_calendar_path()
    try:
        opened = is_session(path, day)
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        sys.exit(f"calendar_unavailable date={day} path={path}: {exc}")
    if not opened:
        record_closed(os.environ["PROFILE"], day, path)
    print("open" if opened else "market_closed")


if __name__ == "__main__":
    main()
