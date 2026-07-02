"""
Periodic snapshot sender (Leader only).

Runs in the background and periodically pushes the current TCB + queue state
to the Controller so it can persist the latest progress.
"""
import time
import threading
import httpx
from app.core.state import state


def _send_snapshot(queue_manager):
    while True:
        time.sleep(30)  # Send every 30 seconds
        if state.role != "LEADER":
            continue
        try:
            payload = {
                "group_id": state.group_id,
                "group_token": state.group_token,
                "node_id": state.sub,
                "tcb_snapshot": {
                    **state.tcb,
                    "queue": queue_manager.get_snapshot(),
                    "completed": queue_manager.completed_count(),
                },
                "global_state": "IN_PROGRESS",
            }
            r = httpx.post(
                f"{state.controller_url}/api/tasks/snapshot",
                json=payload,
                timeout=10,
            )
            r.raise_for_status()
            print(f"[Snapshot] Sent to controller: {r.status_code}")
        except Exception as e:
            print(f"[Snapshot] Failed to send: {e}")


def start_snapshot_thread(queue_manager):
    t = threading.Thread(
        target=_send_snapshot,
        args=(queue_manager,),
        daemon=True,
        name="Thread-Snapshot",
    )
    t.start()
    print("[Snapshot] Periodic snapshot thread started (every 30s).")
