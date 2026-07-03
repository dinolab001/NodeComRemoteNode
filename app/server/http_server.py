"""
Thread 1: FastAPI HTTP server.

Responsibilities:
- Receives requests from the Controller (validated using session_token).
- Exposes node stats for the UI.
- Provides an endpoint for workers to join the group (leader only).
"""
import uvicorn
from fastapi import FastAPI, HTTPException, Header, Depends
from app.core.state import state

http_app = FastAPI(title="NodeCom Compute Node HTTP Server")


def verify_session_token(x_session_token: str = Header(None)):
    """Validates requests from the Controller using the bidirectional session token."""
    if not x_session_token or x_session_token != state.session_token:
        raise HTTPException(status_code=403, detail="Invalid or missing session token")
    return True


def verify_group_token(x_group_token: str = Header(None)):
    """Validates requests from peer nodes using the group token."""
    if not x_group_token or x_group_token != state.group_token:
        raise HTTPException(status_code=403, detail="Invalid or missing group token")
    return True


@http_app.get("/status")
def node_status():
    """Public status — used by the UI thread and health checks."""
    return state.to_dict()


@http_app.get("/controller/ping", dependencies=[Depends(verify_session_token)])
def controller_ping():
    """Controller calls this to verify the node is alive."""
    return {"alive": True, "role": state.role}


@http_app.post("/controller/update-role", dependencies=[Depends(verify_session_token)])
def update_role(payload: dict):
    """Controller can push a role update (e.g. promote a worker to leader after failover)."""
    new_role = payload.get("role")
    if new_role not in ("LEADER", "WORKER", "IDLE"):
        raise HTTPException(status_code=400, detail="Invalid role")
    updates = {"role": new_role}
    if "group_id" in payload:
        updates["group_id"] = payload["group_id"]
    if "group_token" in payload:
        updates["group_token"] = payload["group_token"]
    if "leader_url" in payload:
        updates["leader_url"] = payload["leader_url"]
    if "drive_credentials" in payload:
        creds = payload["drive_credentials"]
        creds.pop("refresh_token", None)
        updates["drive_credentials"] = creds
    if "engineer_jwt_secret" in payload:
        # Only set on leader nodes — used by the dashboard server to verify engineer JWTs
        updates["engineer_jwt_secret"] = payload["engineer_jwt_secret"]
    if "task_id" in payload:
        updates["task_id"] = payload["task_id"]
    if "github_repo_url" in payload:
        updates["github_repo_url"] = payload["github_repo_url"]
    if "global_TCB" in payload:
        updates["tcb"] = payload["global_TCB"]
    state.update(**updates)
    return {"status": "role_updated", "role": new_role}


@http_app.post("/group/worker-announce", dependencies=[Depends(verify_group_token)])
def worker_announce(payload: dict):
    """A new worker announces its URL to the leader node."""
    worker_url = payload.get("url")
    if worker_url and worker_url not in state.worker_urls:
        state.worker_urls.append(worker_url)
    return {"status": "acknowledged", "workers": len(state.worker_urls)}


def run_http_server(port: int):
    """Blocking call — run inside a daemon thread."""
    uvicorn.run(http_app, host="0.0.0.0", port=port, log_level="warning")
