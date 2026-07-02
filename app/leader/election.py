"""
Leader Election (Mesh Network).

When a worker detects the leader is gone (WebSocket drops), it
broadcasts a CANDIDATE message on the mesh. Nodes vote for the
candidate with the highest sub-task completion count (from snapshot).
The winner notifies the Controller.
"""
import asyncio
import json
import websockets
from app.core.state import state
from app.server.ws_client import latest_snapshot
import httpx


async def _broadcast_candidate(peer_urls: list) -> int:
    """Broadcast our candidacy and collect votes. Returns vote count."""
    votes = 0
    my_completed = state.subtasks_completed

    async def contact_peer(url):
        nonlocal votes
        ws_url = url.replace("http://", "ws://").replace("https://", "wss://")
        ws_url = f"{ws_url.rstrip('/')}/ws/mesh"
        try:
            async with websockets.connect(ws_url, open_timeout=5) as ws:
                await ws.send(json.dumps({
                    "type": "election_candidate",
                    "group_token": state.group_token,
                    "candidate_id": state.sub,
                    "completed": my_completed,
                }))
                raw = await asyncio.wait_for(ws.recv(), timeout=5)
                msg = json.loads(raw)
                if msg.get("type") == "vote" and msg.get("for") == state.sub:
                    votes += 1
        except Exception:
            pass

    await asyncio.gather(*[contact_peer(url) for url in peer_urls])
    return votes


async def _run_election(peer_urls: list):
    """Run the election. If we win, notify Controller and take over as leader."""
    total_peers = len(peer_urls)
    print(f"[Election] Starting election among {total_peers} peers...")

    votes = await _broadcast_candidate(peer_urls)
    majority = total_peers // 2 + 1

    print(f"[Election] Received {votes}/{total_peers} votes (need {majority}).")

    if votes >= majority or total_peers == 0:
        print("[Election] Won! Promoting self to LEADER.")
        state.update(role="LEADER")

        # Restore TCB from latest snapshot
        if latest_snapshot:
            state.update(tcb=latest_snapshot.get("tcb", {}))

        # Notify Controller
        try:
            r = httpx.post(
                f"{state.controller_url}/api/groups/failover",
                json={
                    "group_id": state.group_id,
                    "group_token": state.group_token,
                    "new_leader_id": state.sub,
                },
                timeout=10,
            )
            r.raise_for_status()
            print(f"[Election] Controller notified: {r.json()}")
        except Exception as e:
            print(f"[Election] Failed to notify controller: {e}")
    else:
        print("[Election] Lost election. Remaining as worker.")


def trigger_election(peer_urls: list):
    """Entry point — called when a worker detects leader disconnection."""
    asyncio.run(_run_election(peer_urls))


# ─── Mesh WebSocket endpoint (added to http server) ──────────────────────────

async def handle_mesh_election(websocket):
    """
    Handles incoming election messages on the mesh WebSocket endpoint /ws/mesh.
    Votes for the best candidate.
    """
    try:
        raw = await asyncio.wait_for(websocket.recv(), timeout=10)
        msg = json.loads(raw)

        if msg.get("group_token") != state.group_token:
            return

        if msg.get("type") == "election_candidate":
            candidate_id = msg.get("candidate_id")
            their_completed = msg.get("completed", 0)
            my_completed = state.subtasks_completed

            # Vote for whoever has completed more sub-tasks
            if their_completed >= my_completed:
                await websocket.send(json.dumps({
                    "type": "vote",
                    "for": candidate_id,
                }))
            else:
                await websocket.send(json.dumps({
                    "type": "vote",
                    "for": state.sub,  # vote for self
                }))
    except Exception:
        pass
