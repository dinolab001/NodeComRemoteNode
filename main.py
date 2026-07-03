"""
Main entry point for the NodeCom Compute Node.

Threading layout:
  Thread 1 — FastAPI HTTP server (Controller <-> Node comms, group announcements)
  Thread 2 — Task execution (init + subtask loop, task-code layer)
  Thread 3 — UI & Web Games API
  Thread 4 (Leader) — WebSocket server (accepts workers, dispatches subtasks)
  Thread 4 (Worker) — WebSocket client (connects to leader, mesh peers)

Usage:
  python main.py --token <google_auth_token>
"""
import sys
import threading
import argparse
from app.core.config import settings
from app.core.state import state
from app.services.bootstrap import bootstrap


def start_threads():
    role = state.role

    # ── Thread 1: HTTP Server (all roles) ─────────────────────────────────────
    from app.server.http_server import run_http_server
    t_http = threading.Thread(
        target=run_http_server,
        args=(settings.HTTP_PORT,),
        daemon=True,
        name="Thread-HTTP",
    )
    t_http.start()
    print(f"[Main] HTTP server started on port {settings.HTTP_PORT}")

    # ── Thread 7: Dashboard server (all roles) ────────────────────────────────
    from app.server.dashboard_server import run_dashboard_server
    t_dashboard = threading.Thread(
        target=run_dashboard_server,
        args=(settings.DASHBOARD_PORT,),
        daemon=True,
        name="Thread-Dashboard",
    )
    t_dashboard.start()
    print(f"[Main] Dashboard server started on port {settings.DASHBOARD_PORT}")

    # ── Thread 3: UI & Games API (all roles) ──────────────────────────────────
    from app.ui.server import run_ui_server
    t_ui = threading.Thread(
        target=run_ui_server,
        args=(settings.UI_PORT,),
        daemon=True,
        name="Thread-UI",
    )
    t_ui.start()
    print(f"[Main] UI server started on port {settings.UI_PORT}")

    if role == "LEADER":
        # ── Thread 4L: Leader WebSocket server ────────────────────────────────
        from app.server.ws_server import run_ws_server, queue_manager
        t_ws = threading.Thread(
            target=run_ws_server,
            args=(settings.WS_PORT,),
            daemon=True,
            name="Thread-WS-Server",
        )
        t_ws.start()
        print(f"[Main] Leader WS server started on port {settings.WS_PORT}")

        # ── Thread 5L: Periodic snapshot sender ───────────────────────────────
        from app.leader.snapshot import start_snapshot_thread
        start_snapshot_thread(queue_manager)

        # ── Thread 6: Mesh server (leader also participates in mesh) ──────────
        from app.server.ws_mesh import run_mesh_server
        t_mesh = threading.Thread(
            target=run_mesh_server,
            args=(settings.MESH_PORT,),
            daemon=True,
            name="Thread-Mesh",
        )
        t_mesh.start()
        print(f"[Main] Mesh server started on port {settings.MESH_PORT}")

        # ── Thread 2L: Leader task runner ─────────────────────────────────────
        from app.task.runner import run_task_leader
        t_task = threading.Thread(
            target=run_task_leader,
            daemon=True,
            name="Thread-Task-Leader",
        )
        t_task.start()
        print("[Main] Leader task runner started.")

    elif role == "WORKER":
        # ── Thread 6: Mesh server (receive snapshots + election msgs) ─────────
        from app.server.ws_mesh import run_mesh_server
        t_mesh = threading.Thread(
            target=run_mesh_server,
            args=(settings.MESH_PORT,),
            daemon=True,
            name="Thread-Mesh",
        )
        t_mesh.start()
        print(f"[Main] Mesh server started on port {settings.MESH_PORT}")

        # ── Thread 2W: Worker task runner (waits for signal) ──────────────────
        from app.task.runner import run_task_worker
        t_task = threading.Thread(
            target=run_task_worker,
            daemon=True,
            name="Thread-Task-Worker",
        )
        t_task.start()

        # ── Thread 4W: Worker WebSocket client (connect to leader + mesh) ─────
        from app.server.ws_client import run_worker_client
        t_ws = threading.Thread(
            target=run_worker_client,
            args=(state.leader_url,),
            daemon=True,
            name="Thread-WS-Client",
        )
        t_ws.start()
        print(f"[Main] Worker WS client started. Connecting to leader: {state.leader_url}")

    else:
        print("[Main] Node is IDLE. Waiting for task assignment.")

    # Keep the main thread alive
    try:
        while True:
            threading.Event().wait(timeout=60)
    except KeyboardInterrupt:
        print("[Main] Shutting down.")


def main():
    parser = argparse.ArgumentParser(description="NodeCom Compute Node")
    parser.add_argument(
        "--token",
        required=True,
        help="Google OAuth ID token for authentication with the Controller.",
    )
    args = parser.parse_args()

    print("[Main] Starting NodeCom Compute Node...")
    bootstrap(args.token)
    print(f"[Main] Bootstrap complete. Role: {state.role}")
    start_threads()


if __name__ == "__main__":
    main()
