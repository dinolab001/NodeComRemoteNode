"""
Leader's WebSocket server (Thread 4 — Leader only).

Responsibilities:
- Accepts incoming WebSocket connections from worker nodes.
- Authenticates them using the group token.
- Assigns sub-tasks from the queue to workers.
- Receives completed results from workers and updates the TCB.
- Broadcasts queue state / TCB snapshots to all connected workers for redundancy.
"""
import asyncio
import json
import websockets
from websockets.server import WebSocketServerProtocol
from app.core.state import state
from app.leader.queue_manager import QueueManager

connected_workers: dict[str, WebSocketServerProtocol] = {}
queue_manager = QueueManager()


async def handle_worker(websocket: WebSocketServerProtocol):
    """Handle a single connected worker WebSocket."""
    worker_id = None
    try:
        # --- Auth handshake ---
        auth_msg = await asyncio.wait_for(websocket.recv(), timeout=10)
        auth = json.loads(auth_msg)

        if auth.get("group_token") != state.group_token:
            await websocket.send(json.dumps({"error": "invalid_group_token"}))
            return

        worker_id = auth.get("worker_id")
        connected_workers[worker_id] = websocket
        print(f"[WS-Server] Worker connected: {worker_id} ({len(connected_workers)} total)")

        # Send the task program to the worker
        await websocket.send(json.dumps({
            "type": "task_program",
            "github_repo_url": state.github_repo_url,
            "task_id": state.task_id,
            "group_token": state.group_token,
        }))

        # Main message loop
        async for raw in websocket:
            msg = json.loads(raw)
            msg_type = msg.get("type")

            if msg_type == "request_subtask":
                subtask = queue_manager.assign_next(worker_id)
                if subtask:
                    await websocket.send(json.dumps({"type": "subtask", **subtask}))
                else:
                    await websocket.send(json.dumps({"type": "no_more_subtasks"}))

            elif msg_type == "subtask_complete":
                subtask_id = msg.get("subtask_id")
                result = msg.get("result")
                queue_manager.mark_done(subtask_id, worker_id, result)
                state.update(
                    subtasks_completed=queue_manager.completed_count()
                )
                # Send the next sub-task immediately
                next_subtask = queue_manager.assign_next(worker_id)
                if next_subtask:
                    await websocket.send(json.dumps({"type": "subtask", **next_subtask}))
                else:
                    await websocket.send(json.dumps({"type": "no_more_subtasks"}))
                # Broadcast updated TCB snapshot to all workers for redundancy
                await broadcast_snapshot()

            elif msg_type == "heartbeat":
                await websocket.send(json.dumps({"type": "heartbeat_ack"}))

    except (websockets.exceptions.ConnectionClosed, asyncio.TimeoutError):
        pass
    finally:
        if worker_id and worker_id in connected_workers:
            del connected_workers[worker_id]
            print(f"[WS-Server] Worker disconnected: {worker_id}")


async def broadcast_snapshot():
    """Push the current TCB + queue state to all connected workers for redundancy."""
    snapshot = {
        "type": "tcb_snapshot",
        "tcb": state.tcb,
        "queue": queue_manager.get_snapshot(),
    }
    data = json.dumps(snapshot)
    dead = []
    for wid, ws in connected_workers.items():
        try:
            await ws.send(data)
        except Exception:
            dead.append(wid)
    for wid in dead:
        connected_workers.pop(wid, None)


async def _run_ws_server(port: int):
    async with websockets.serve(handle_worker, "0.0.0.0", port):
        print(f"[WS-Server] Leader WebSocket server listening on port {port}")
        await asyncio.Future()  # run forever


def run_ws_server(port: int):
    """Blocking call — run inside a daemon thread."""
    asyncio.run(_run_ws_server(port))
