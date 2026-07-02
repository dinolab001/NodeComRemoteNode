"""
Mesh WebSocket server.

Each worker node runs this server to accept connections from peer workers
for TCB snapshot sharing and leader election messaging.
"""
import asyncio
import json
import websockets
from app.core.state import state
from app.leader.election import handle_mesh_election

_mesh_peers: dict = {}  # peer_id -> websocket


async def handle_mesh_peer(websocket):
    """Handle a single peer connection on the mesh."""
    peer_id = None
    try:
        raw = await asyncio.wait_for(websocket.recv(), timeout=10)
        msg = json.loads(raw)

        if msg.get("group_token") != state.group_token:
            await websocket.send(json.dumps({"error": "invalid_group_token"}))
            return

        msg_type = msg.get("type", "")

        if msg_type == "election_candidate":
            # Delegate to election handler
            await handle_mesh_election(websocket)
            return

        # Otherwise it's a regular peer announcing itself for snapshot sharing
        peer_id = msg.get("worker_id")
        if peer_id:
            _mesh_peers[peer_id] = websocket
            print(f"[Mesh] Peer connected: {peer_id}")

        async for raw in websocket:
            msg = json.loads(raw)
            if msg.get("type") == "tcb_snapshot":
                # Update our local snapshot cache
                state.update(tcb=msg.get("tcb", {}))

    except (websockets.exceptions.ConnectionClosed, asyncio.TimeoutError):
        pass
    finally:
        if peer_id and peer_id in _mesh_peers:
            del _mesh_peers[peer_id]
            print(f"[Mesh] Peer disconnected: {peer_id}")


async def broadcast_to_mesh(tcb: dict, queue_snapshot: list):
    """Push TCB + queue to all connected peers."""
    data = json.dumps({"type": "tcb_snapshot", "tcb": tcb, "queue": queue_snapshot})
    dead = []
    for pid, ws in _mesh_peers.items():
        try:
            await ws.send(data)
        except Exception:
            dead.append(pid)
    for pid in dead:
        _mesh_peers.pop(pid, None)


async def _run_mesh_server(port: int):
    async with websockets.serve(handle_mesh_peer, "0.0.0.0", port):
        print(f"[Mesh] Mesh WebSocket server listening on port {port}")
        await asyncio.Future()


def run_mesh_server(port: int):
    """Blocking call — run inside a daemon thread."""
    asyncio.run(_run_mesh_server(port))
