from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    # The single well-known entry point for the NodeCom network.
    # All nodes contact this to discover the current controller URL.
    PRIMARY_BACKEND_URL: str = "https://nodecomnetwork.dinolab001.dpdns.org"
    # The node's own public URL (set via env or auto-detected)
    NODE_URL: str = "http://localhost:9000"
    # Port for the node's internal FastAPI HTTP server
    HTTP_PORT: int = 9000
    # Port for the leader's WebSocket server (only used if LEADER)
    WS_PORT: int = 9001
    # Port for the UI / web games API
    UI_PORT: int = 9002
    # Port for the mesh WebSocket server (peer-to-peer)
    MESH_PORT: int = 9003
    # Port for the dashboard WebSocket / HTTP server (engineer & admin dashboards)
    DASHBOARD_PORT: int = 9004
    # Explicit dashboard URL override — set this when the port-swap derivation
    # won't work (e.g. Google Colab, where each port has its own proxy URL).
    # If empty, bootstrap.py derives it from NODE_URL by replacing the port.
    DASHBOARD_URL: str = ""

    class Config:
        env_file = ".env"


settings = Settings()
