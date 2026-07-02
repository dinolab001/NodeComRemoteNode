from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    # Hard-coded primary backend URL — this is the single well-known entry point
    PRIMARY_BACKEND_URL: str = "http://localhost:8001"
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

    class Config:
        env_file = ".env"


settings = Settings()
