"""
Global in-memory state for this compute node.
All threads share this state object. Access is intended to be read-heavy
after bootstrap; writes are locked where necessary.
"""
import threading
from typing import Optional, Dict, Any, List


class NodeState:
    def __init__(self):
        self._lock = threading.Lock()

        # Identity
        self.sub: Optional[str] = None            # Google OAuth sub (node primary key)
        self.gmail: Optional[str] = None
        self.session_token: Optional[str] = None  # Issued by Controller — used for ctrl<->node comms
        self.controller_url: Optional[str] = None

        # Role: "IDLE" | "LEADER" | "WORKER"
        self.role: str = "IDLE"

        # Group
        self.group_id: Optional[str] = None
        self.group_token: Optional[str] = None    # Used for all intra-group comms

        # Task
        self.task_id: Optional[str] = None
        self.github_repo_url: Optional[str] = None
        self.tcb: Dict[str, Any] = {}             # Full TCB (leader only)
        self.drive_credentials: Optional[Dict[str, Any]] = None  # Access token (no refresh token)

        # Leader state
        self.leader_url: Optional[str] = None     # URL of the group leader (for workers)
        self.worker_urls: List[str] = []          # Known worker URLs (for leader)
        self.queue: List[Dict[str, Any]] = []     # Sub-task queue (leader only)

        # Scores / stats
        self.score: int = 0
        self.subtasks_completed: int = 0

        # Engineer dashboard auth
        self.engineer_jwt_secret: Optional[str] = None  # Pushed by controller on task assignment
        self.dashboard_url: Optional[str] = None         # This node's own dashboard URL

    def update(self, **kwargs):
        with self._lock:
            for k, v in kwargs.items():
                if hasattr(self, k):
                    setattr(self, k, v)

    def to_dict(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "sub": self.sub,
                "gmail": self.gmail,
                "role": self.role,
                "group_id": self.group_id,
                "task_id": self.task_id,
                "score": self.score,
                "subtasks_completed": self.subtasks_completed,
                "worker_count": len(self.worker_urls),
            }


# Singleton shared across all threads
state = NodeState()
