"""
Command-line control and status for the pipeline components (the dashboard will use the same functions).

    python -m backend.streaming.control status
    python -m backend.streaming.control pause     # consumer stops reading; producer can keep publishing
    python -m backend.streaming.control resume
"""
import sys
from datetime import datetime, timezone

from backend.config import OFFLINE_AFTER_S
from backend.database import db
from backend.streaming.consumer import PAUSE_FLAG


def age_seconds(updated_at: str) -> float:
    return (datetime.now(timezone.utc) - datetime.fromisoformat(updated_at)).total_seconds()


def effective_state(row: dict) -> str:
    """A component that stopped sending heartbeats is shown as offline, whatever its last state was."""
    final = {"stopped", "finished"}
    if row["state"] not in final and age_seconds(row["updated_at"]) > OFFLINE_AFTER_S:
        return "offline"
    return row["state"]


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "status"
    conn = db.connect()
    if cmd == "pause":
        db.set_flag(conn, PAUSE_FLAG, "1"); print("Pause requested: the consumer will stop reading new messages.")
    elif cmd == "resume":
        db.set_flag(conn, PAUSE_FLAG, "0"); print("Resume requested: the consumer will read the backlog.")
    elif cmd != "status":
        print(__doc__); return
    print(f"\nPause flag: {'ON' if db.get_flag(conn, PAUSE_FLAG) == '1' else 'off'}")
    for row in db.get_component_status(conn):
        d = row["detail"]
        print(f"{row['name']:<9} {effective_state(row):<9} (heartbeat {age_seconds(row['updated_at']):.1f}s ago) "
              + ", ".join(f"{k}={v}" for k, v in d.items() if k in
                          ("sent", "acked", "failed", "consumed", "stored", "rejected", "errors", "last_error") and v not in (None, 0)))


if __name__ == "__main__":
    main()