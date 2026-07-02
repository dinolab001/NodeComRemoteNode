"""
Bootstrap service: the first thing the node does on startup.
Flow:
  1. Ping Primary Backend -> get Controller URL
  2. POST to Controller /api/nodes/register with Google Auth Token + node URL
  3. Receive session_token, role, group_token, and role-specific context
  4. Populate global NodeState
"""
import httpx
from app.core.config import settings
from app.core.state import state


def get_controller_url() -> str:
    """Fetch the active Controller URL from the Primary Backend."""
    resp = httpx.get(f"{settings.PRIMARY_BACKEND_URL}/api/network", timeout=10)
    resp.raise_for_status()
    data = resp.json()
    url = data.get("controller_url") or data.get("url")
    if not url:
        raise ValueError(f"Primary backend returned unexpected shape: {data}")
    return url


def register_with_controller(google_auth_token: str, controller_url: str) -> dict:
    """Send auth token + node URL to the Controller and get role assignment."""
    resp = httpx.post(
        f"{controller_url}/api/nodes/register",
        json={
            "google_auth_token": google_auth_token,
            "url_addr": settings.NODE_URL,
        },
        timeout=15,
    )
    resp.raise_for_status()
    return resp.json()


def bootstrap(google_auth_token: str):
    """
    Full bootstrap sequence. Populates global `state`.
    Called once at node startup before any thread is started.
    """
    print("[Bootstrap] Contacting Primary Backend for Controller URL...")
    controller_url = get_controller_url()
    state.update(controller_url=controller_url)
    print(f"[Bootstrap] Controller URL: {controller_url}")

    print("[Bootstrap] Registering with Controller...")
    result = register_with_controller(google_auth_token, controller_url)
    print(f"[Bootstrap] Assigned role: {result.get('role')}")

    role = result.get("role", "IDLE")
    state.update(
        role=role,
        session_token=result.get("session_token"),
        group_id=result.get("group_id"),
        group_token=result.get("group_token"),
        task_id=result.get("task_id"),
        github_repo_url=result.get("github_repo_url"),
        tcb=result.get("global_TCB") or {},
    )

    if role == "LEADER":
        drive_creds = result.get("drive_credentials")
        if drive_creds:
            # Strip refresh token before storing — belt-and-suspenders
            drive_creds.pop("refresh_token", None)
        state.update(drive_credentials=drive_creds)
        print("[Bootstrap] Node is LEADER. Drive credentials loaded (refresh token stripped).")

    elif role == "WORKER":
        state.update(leader_url=result.get("leader_url"))
        print(f"[Bootstrap] Node is WORKER. Leader URL: {state.leader_url}")

    else:
        print("[Bootstrap] No active task. Node is IDLE.")
