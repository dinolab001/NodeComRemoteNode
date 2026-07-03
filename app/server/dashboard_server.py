"""
Thread 7: Dashboard communication server.

Hosts two transports on DASHBOARD_PORT (default: 9004):
  - HTTP  GET  /dashboard/status         — public snapshot (no auth)
  - HTTP  GET  /dashboard/group          — group details (requires engineer JWT)
  - HTTP  GET  /dashboard/task           — task details (requires engineer JWT)
  - HTTP  POST /dashboard/upload         — engineer uploads task files (leader only)
  - HTTP  GET  /dashboard/upload/status  — check upload progress
  - WS    /dashboard/ws                  — real-time broadcast (requires engineer JWT via ?token=)

Engineer JWTs are verified locally using state.engineer_jwt_secret, which the controller
pushes to the leader node when a task is assigned.  Worker nodes use the same secret
(propagated via the leader if needed) or simply verify via the controller.

Dashboards can connect to any node's /dashboard/ws, but they will get the richest data
from the leader node (which holds the full TCB and worker list).
"""
import asyncio
import json
import uvicorn
import httpx
import jwt as pyjwt
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect, Query, UploadFile, File, Form
from fastapi.middleware.cors import CORSMiddleware
from app.core.state import state

dashboard_app = FastAPI(title="NodeCom Dashboard Server")

dashboard_app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Registry of active WebSocket connections
_active_ws: list[WebSocket] = []

# Upload state (one upload at a time per leader node)
_upload_state: dict = {"status": "idle", "progress": 0, "filename": None, "error": None}


# ─── JWT verification ─────────────────────────────────────────────────────────

def _verify_jwt(token: str) -> dict:
    """
    Verify an engineer JWT using the secret stored in node state.
    Raises HTTPException on failure.
    """
    secret = state.engineer_jwt_secret
    if not secret:
        raise HTTPException(
            status_code=503,
            detail="No engineer JWT secret configured on this node yet "
                   "(task may not have been assigned yet).",
        )
    try:
        payload = pyjwt.decode(token, secret, algorithms=["HS256"])
        if payload.get("type") != "engineer":
            raise pyjwt.InvalidTokenError("Not an engineer token")
        return payload
    except pyjwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="Engineer token expired")
    except pyjwt.PyJWTError as e:
        raise HTTPException(status_code=401, detail=f"Invalid engineer token: {e}")


def _bearer_payload(authorization: str | None) -> dict:
    """Extract and verify JWT from 'Authorization: Bearer <token>' header."""
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing or malformed Authorization header")
    return _verify_jwt(authorization.removeprefix("Bearer "))


# ─── HTTP Endpoints ───────────────────────────────────────────────────────────

@dashboard_app.get("/dashboard/status")
def get_status():
    """
    Public node snapshot — no auth required.
    Returns role, task_id, score, and worker count.
    """
    return state.to_dict()


@dashboard_app.get("/dashboard/group")
def get_group(authorization: str | None = None):
    """
    Detailed group information.
    Requires: Authorization: Bearer <engineer_jwt>
    """
    _bearer_payload(authorization)
    return {
        "group_id": state.group_id,
        "role": state.role,
        "leader_url": state.leader_url,
        "worker_urls": state.worker_urls,
        "worker_count": len(state.worker_urls),
        "group_token_present": bool(state.group_token),
    }


@dashboard_app.get("/dashboard/task")
def get_task(authorization: str | None = None):
    """
    Current task information including TCB snapshot.
    Requires: Authorization: Bearer <engineer_jwt>
    """
    _bearer_payload(authorization)
    return {
        "task_id": state.task_id,
        "github_repo_url": state.github_repo_url,
        "tcb": state.tcb,
        "role": state.role,
        "subtasks_completed": state.subtasks_completed,
    }


# ─── Upload Endpoint (leader only) ───────────────────────────────────────────

@dashboard_app.post("/dashboard/upload")
async def upload_task_file(
    token: str = Form(..., description="Engineer JWT token"),
    task_id: str = Form(..., description="Task ID this file belongs to"),
    file: UploadFile = File(...),
):
    """
    Engineer uploads a required task file (e.g. a .blend file) directly to
    the leader node.  The leader then:
      1. Requests a Drive quota from the controller
      2. Uploads the file to Google Drive
      3. Reports the file_id back to the controller (/api/tasks/upload/verify)
      4. Controller flips the task state from PENDING_UPLOAD → PENDING

    Only the leader node can accept uploads.  The task_id must match the
    leader's currently assigned task — preventing cross-task contamination
    when multiple engineers create simultaneous tasks.
    """
    global _upload_state

    # Auth
    _verify_jwt(token)

    # Role guard — only leader handles uploads
    if state.role != "LEADER":
        raise HTTPException(
            status_code=403,
            detail=f"This node is a {state.role}, not a LEADER. "
                   "Upload must be sent to the leader node.",
        )

    # Task-ID guard — prevents Engineer B's upload going to Engineer A's leader
    if state.task_id != task_id:
        raise HTTPException(
            status_code=409,
            detail=f"This leader node is assigned to task {state.task_id!r}, "
                   f"not {task_id!r}. Each task has its own leader node.",
        )

    # Reject concurrent uploads
    if _upload_state["status"] == "uploading":
        raise HTTPException(
            status_code=409,
            detail="An upload is already in progress on this node. Please wait.",
        )

    _upload_state = {"status": "uploading", "progress": 0,
                     "filename": file.filename, "error": None}
    await broadcast_event({"type": "upload_started", "filename": file.filename})

    try:
        file_bytes = await file.read()
        _upload_state["progress"] = 50

        # ── Step 1: Request Drive quota from controller ───────────────────────
        controller_url = state.controller_url
        if not controller_url or not state.group_id or not state.group_token:
            raise RuntimeError("Node is missing controller URL or group credentials")

        async with httpx.AsyncClient(timeout=30.0) as client:
            quota_resp = await client.post(
                f"{controller_url}/api/tasks/quota",
                json={
                    "group_id": state.group_id,
                    "group_token": state.group_token,
                    "estimated_size_bytes": len(file_bytes),
                },
            )
            if quota_resp.status_code != 200:
                raise RuntimeError(f"Quota request failed: {quota_resp.text}")
            quota = quota_resp.json()

        _upload_state["progress"] = 60

        # ── Step 2: Upload to Google Drive ───────────────────────────────────
        # TODO: Integrate the google-api-python-client here using quota["credentials"]
        # For now we record a placeholder file_id and checksum.
        # Replace with actual Drive SDK call when credentials are available.
        drive_file_id = f"placeholder_{task_id}_{file.filename}"
        checksum = str(hash(file_bytes))
        _upload_state["progress"] = 90

        # ── Step 3: Report to controller ─────────────────────────────────────
        async with httpx.AsyncClient(timeout=15.0) as client:
            verify_resp = await client.post(
                f"{controller_url}/api/tasks/upload/verify",
                json={
                    "group_id": state.group_id,
                    "group_token": state.group_token,
                    "task_id": task_id,
                    "drive_file_id": drive_file_id,
                    "checksum": checksum,
                },
            )
            if verify_resp.status_code != 200:
                raise RuntimeError(f"Upload verify failed: {verify_resp.text}")

        _upload_state = {"status": "done", "progress": 100,
                         "filename": file.filename, "error": None}
        await broadcast_event({"type": "upload_complete", "filename": file.filename,
                               "drive_file_id": drive_file_id})

        return {
            "status": "uploaded",
            "filename": file.filename,
            "drive_file_id": drive_file_id,
            "task_id": task_id,
        }

    except Exception as exc:
        _upload_state = {"status": "error", "progress": 0,
                         "filename": file.filename, "error": str(exc)}
        await broadcast_event({"type": "upload_error", "error": str(exc)})
        raise HTTPException(status_code=500, detail=str(exc))


@dashboard_app.get("/dashboard/upload/status")
def get_upload_status(token: str = Query(...)):
    """Poll upload progress (0-100). Auth required."""
    _verify_jwt(token)
    return _upload_state


# ─── WebSocket Endpoint ───────────────────────────────────────────────────────

@dashboard_app.websocket("/dashboard/ws")
async def dashboard_ws(
    websocket: WebSocket,
    token: str = Query(..., description="Engineer JWT token"),
):
    """
    Real-time dashboard WebSocket.

    Connect with:  ws://<node_host>:9004/dashboard/ws?token=<engineer_jwt>

    Broadcasts a full state snapshot every 2 seconds.
    Clients can also send {"type": "ping"} to test connectivity.
    """
    # Verify before accepting the connection
    try:
        _verify_jwt(token)
    except HTTPException as e:
        await websocket.close(code=4001, reason=e.detail)
        return

    await websocket.accept()
    _active_ws.append(websocket)
    print(f"[Dashboard] Engineer connected via WS. Active connections: {len(_active_ws)}")

    try:
        # Send immediate snapshot on connect
        await websocket.send_text(json.dumps(_build_snapshot()))

        # Heartbeat + push loop
        async def _broadcast_loop():
            while True:
                await asyncio.sleep(2)
                snapshot = json.dumps(_build_snapshot())
                for ws in list(_active_ws):
                    try:
                        await ws.send_text(snapshot)
                    except Exception:
                        pass  # stale connections are cleaned in the outer handler

        broadcast_task = asyncio.create_task(_broadcast_loop())

        # Listen for client messages (ping etc.)
        while True:
            try:
                data = await asyncio.wait_for(websocket.receive_text(), timeout=30)
                msg = json.loads(data)
                if msg.get("type") == "ping":
                    await websocket.send_text(json.dumps({"type": "pong"}))
            except asyncio.TimeoutError:
                # No message from client for 30s — send keepalive
                await websocket.send_text(json.dumps({"type": "keepalive"}))

    except WebSocketDisconnect:
        print("[Dashboard] Engineer disconnected from WS.")
    except Exception as e:
        print(f"[Dashboard] WS error: {e}")
    finally:
        if websocket in _active_ws:
            _active_ws.remove(websocket)
        broadcast_task.cancel()


def _build_snapshot() -> dict:
    """Build a full state snapshot dict for broadcasting."""
    return {
        "type": "state_update",
        "node": state.to_dict(),
        "task": {
            "task_id": state.task_id,
            "github_repo_url": state.github_repo_url,
            "subtasks_completed": state.subtasks_completed,
            "tcb_keys": list(state.tcb.keys()) if state.tcb else [],
        },
        "group": {
            "group_id": state.group_id,
            "leader_url": state.leader_url,
            "worker_count": len(state.worker_urls),
        },
    }


# ─── Broadcast helper (callable from other threads) ──────────────────────────

async def broadcast_event(event: dict):
    """Push an arbitrary event to all connected dashboard clients."""
    msg = json.dumps(event)
    for ws in list(_active_ws):
        try:
            await ws.send_text(msg)
        except Exception:
            pass


# ─── Entry point ─────────────────────────────────────────────────────────────

def run_dashboard_server(port: int):
    """Blocking call — run inside a daemon thread."""
    uvicorn.run(dashboard_app, host="0.0.0.0", port=port, log_level="warning")
