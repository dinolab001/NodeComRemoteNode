"""
Thread 3: UI & Web Games API server.

Exposes:
- Node stats (score, role, subtasks completed, account info).
- A simple API for web-based games to read/write per-account in-game data.
"""
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from app.core.state import state

ui_app = FastAPI(title="NodeCom Node UI & Games API")

ui_app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# In-memory game data store (keyed by account sub)
_game_data: dict = {}


# ─── Node Stats ───────────────────────────────────────────────────────────────

@ui_app.get("/ui/stats")
def get_stats():
    """Returns current node stats for the local UI."""
    return {
        **state.to_dict(),
        "controller_url": state.controller_url,
        "github_repo_url": state.github_repo_url,
    }


# ─── Web Games API ────────────────────────────────────────────────────────────

class GameDataPayload(BaseModel):
    data: dict


@ui_app.get("/games/data/{account_id}")
def get_game_data(account_id: str):
    """Fetch in-game data for an account."""
    return {"account_id": account_id, "data": _game_data.get(account_id, {})}


@ui_app.post("/games/data/{account_id}")
def set_game_data(account_id: str, payload: GameDataPayload):
    """Save in-game data for an account."""
    _game_data[account_id] = payload.data
    return {"status": "saved"}


@ui_app.delete("/games/data/{account_id}")
def delete_game_data(account_id: str):
    """Delete in-game data for an account."""
    _game_data.pop(account_id, None)
    return {"status": "deleted"}


@ui_app.get("/games/assets/{asset_name}")
def get_game_asset(asset_name: str):
    """Placeholder for serving game assets (extend to serve static files)."""
    raise HTTPException(status_code=501, detail="Asset serving not yet implemented.")


def run_ui_server(port: int):
    """Blocking call — run inside a daemon thread."""
    uvicorn.run(ui_app, host="0.0.0.0", port=port, log_level="warning")
