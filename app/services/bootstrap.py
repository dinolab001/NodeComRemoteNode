"""
Bootstrap service: the first thing the node does on startup.
Flow:
  1. Ping Primary Backend -> get Controller URL
  2. POST to Controller /api/nodes/register with Google Auth Token + node URL + dashboard URL
  3. Receive session_token, role, group_token, and role-specific context
  4. Populate global NodeState
"""
import httpx
from app.core.config import settings
from app.core.state import state


def get_controller_url() -> str:
    """Fetch the active Controller URL from the Primary Backend."""
    resp = httpx.get(f"{settings.PRIMARY_BACKEND_URL}/api/network/", timeout=10, follow_redirects=True)
    resp.raise_for_status()
    data = resp.json()
    url = data.get("controller_url") or data.get("url")
    if not url:
        raise ValueError(f"Primary backend returned unexpected shape: {data}")
    return url


def _derive_dashboard_url() -> str:
    """
    Resolve the dashboard server URL.

    Priority order:
      1. settings.DASHBOARD_URL — set explicitly via env var.
         Used in Google Colab where each port has its own proxy URL:
           os.environ['DASHBOARD_URL'] = eval_js(f'google.colab.kernel.proxyPort({DASHBOARD_PORT})')

      2. Port-swap from NODE_URL — used locally and on regular servers.
         e.g. http://192.168.1.10:9000  →  http://192.168.1.10:9004

      3. Fallback: http://localhost:<DASHBOARD_PORT>
    """
    # Priority 1: explicit override (Colab / custom deployments)
    if settings.DASHBOARD_URL:
        return settings.DASHBOARD_URL

    # Priority 2: derive from NODE_URL by replacing the port
    base = settings.NODE_URL  # e.g. http://host:9000
    try:
        last_colon = base.rfind(":")
        if last_colon != -1 and base[last_colon + 1:].isdigit():
            return f"{base[:last_colon]}:{settings.DASHBOARD_PORT}"
    except Exception:
        pass

    # Priority 3: localhost fallback
    return f"http://localhost:{settings.DASHBOARD_PORT}"


def register_with_controller(google_auth_token: str, controller_url: str) -> dict:
    """Send auth token + node URL to the Controller and get role assignment."""
    dashboard_url = _derive_dashboard_url()
    resp = httpx.post(
        f"{controller_url}/api/nodes/register",
        json={
            "google_auth_token": google_auth_token,
            "url_addr": settings.NODE_URL,
            "dashboard_url": dashboard_url,
        },
        timeout=15,
        follow_redirects=True,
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

    # Store this node's dashboard URL in state
    dashboard_url = _derive_dashboard_url()
    state.update(dashboard_url=dashboard_url)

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

        # engineer_jwt_secret is pushed via /controller/update-role when the
        # controller calls notify_idle_nodes — nothing to do here for leader
        print("[Bootstrap] Node is LEADER. Drive credentials loaded (refresh token stripped).")

    elif role == "WORKER":
        state.update(leader_url=result.get("leader_url"))
        print(f"[Bootstrap] Node is WORKER. Leader URL: {state.leader_url}")

    else:
        print("[Bootstrap] No active task. Node is IDLE.")
