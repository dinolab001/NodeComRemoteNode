"""
Worker WebSocket client (Thread 3 — Worker).

Responsibilities:
- Connect to the leader WebSocket server using the group token.
- Receive and load the task program from the leader.
- Request sub-tasks, execute them, and send results back.
- Store received TCB snapshots for leader election readiness.
- Connect to peer worker nodes (mesh) for redundancy.
"""
import asyncio
import json
import threading
import websockets
from app.core.state import state

# Latest TCB snapshot received from the leader (used for failover)
latest_snapshot: dict = {}


async def _run_worker_client(leader_url: str):
    ws_url = leader_url.replace("http://", "ws://").replace("https://", "wss://")
    ws_url = f"{ws_url.rstrip('/')}/ws"

    print(f"[WS-Client] Connecting to leader at {ws_url}")
    async with websockets.connect(ws_url) as ws:
        # Auth handshake
        await ws.send(json.dumps({
            "group_token": state.group_token,
            "worker_id": state.sub,
        }))

        async for raw in ws:
            msg = json.loads(raw)
            msg_type = msg.get("type")

            if msg_type == "task_program":
                # Leader sent us the task program details
                state.update(
                    github_repo_url=msg.get("github_repo_url"),
                    task_id=msg.get("task_id"),
                )
                print(f"[WS-Client] Received task program: {msg.get('github_repo_url')}")
                # Signal task runner to start
                from app.task.runner import signal_task_ready
                signal_task_ready()
                # Ask for first sub-task
                await ws.send(json.dumps({"type": "request_subtask"}))

            elif msg_type == "subtask":
                subtask_id = msg.get("subtask_id")
                params = msg.get("params", {})
                print(f"[WS-Client] Received sub-task: {subtask_id}")
                # Run the sub-task (blocking call in executor to avoid blocking the event loop)
                loop = asyncio.get_event_loop()
                result = await loop.run_in_executor(
                    None, _execute_subtask, subtask_id, params
                )
                await ws.send(json.dumps({
                    "type": "subtask_complete",
                    "subtask_id": subtask_id,
                    "result": result,
                }))

            elif msg_type == "no_more_subtasks":
                print("[WS-Client] All sub-tasks done.")
                break

            elif msg_type == "tcb_snapshot":
                # Store snapshot for election readiness
                global latest_snapshot
                latest_snapshot = msg
                state.update(tcb=msg.get("tcb", {}))

            elif msg_type == "heartbeat_ack":
                pass


def _execute_subtask(subtask_id: str, params: dict):
    """Delegate to the task runner's execute function."""
    from app.task.runner import execute_subtask
    return execute_subtask(subtask_id, params)


def run_worker_client(leader_url: str):
    """Blocking call — run inside a daemon thread."""
    asyncio.run(_run_worker_client(leader_url))


# ─── Mesh peer connections ────────────────────────────────────────────────────

async def _connect_to_peer(peer_url: str):
    """Connect to a peer worker node and exchange TCB snapshots."""
    ws_url = peer_url.replace("http://", "ws://").replace("https://", "wss://")
    ws_url = f"{ws_url.rstrip('/')}/ws/mesh"
    try:
        async with websockets.connect(ws_url) as ws:
            await ws.send(json.dumps({
                "group_token": state.group_token,
                "worker_id": state.sub,
            }))
            async for raw in ws:
                msg = json.loads(raw)
                if msg.get("type") == "tcb_snapshot":
                    global latest_snapshot
                    latest_snapshot = msg
    except Exception as e:
        print(f"[Mesh] Connection to peer {peer_url} lost: {e}")


def connect_to_mesh(peer_urls: list):
    """Connect to each peer worker in a separate coroutine."""
    async def run_all():
        await asyncio.gather(*[_connect_to_peer(url) for url in peer_urls])
    asyncio.run(run_all())
