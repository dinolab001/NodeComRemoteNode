"""
Leader queue manager.

Tracks the queue of sub-tasks. Each entry is a Sub-Task Control Block (STCB):
{
    "subtask_id": str,      # Unique ID
    "params": dict,         # Sub-task specific parameters (from task program)
    "status": str,          # "pending" | "taken" | "done" | "failed"
    "assigned_to": str,     # worker_id
    "result": any,          # Result data from the worker
}
"""
import uuid
import threading
from typing import Optional, Any, List, Dict


class QueueManager:
    def __init__(self):
        self._lock = threading.Lock()
        self._queue: List[Dict] = []

    def populate(self, subtasks: List[Dict]):
        """Called by the task program's distribution logic to seed the queue."""
        with self._lock:
            self._queue = [
                {
                    "subtask_id": str(uuid.uuid4()),
                    "params": s,
                    "status": "pending",
                    "assigned_to": None,
                    "result": None,
                }
                for s in subtasks
            ]
        print(f"[QueueManager] Queue populated with {len(self._queue)} sub-tasks.")

    def assign_next(self, worker_id: str) -> Optional[Dict]:
        """Assign the next pending sub-task to a worker. Returns None if none available."""
        with self._lock:
            for stcb in self._queue:
                if stcb["status"] == "pending":
                    stcb["status"] = "taken"
                    stcb["assigned_to"] = worker_id
                    return {
                        "subtask_id": stcb["subtask_id"],
                        "params": stcb["params"],
                    }
        return None

    def mark_done(self, subtask_id: str, worker_id: str, result: Any):
        """Mark a sub-task as done and store its result."""
        with self._lock:
            for stcb in self._queue:
                if stcb["subtask_id"] == subtask_id and stcb["assigned_to"] == worker_id:
                    stcb["status"] = "done"
                    stcb["result"] = result
                    return

    def mark_failed(self, subtask_id: str):
        """Re-queue a failed sub-task."""
        with self._lock:
            for stcb in self._queue:
                if stcb["subtask_id"] == subtask_id:
                    stcb["status"] = "pending"
                    stcb["assigned_to"] = None

    def completed_count(self) -> int:
        with self._lock:
            return sum(1 for s in self._queue if s["status"] == "done")

    def all_done(self) -> bool:
        with self._lock:
            return all(s["status"] in ("done", "failed") for s in self._queue)

    def get_snapshot(self) -> List[Dict]:
        """Return a JSON-serialisable snapshot of the full queue."""
        with self._lock:
            return [
                {
                    "subtask_id": s["subtask_id"],
                    "status": s["status"],
                    "assigned_to": s["assigned_to"],
                }
                for s in self._queue
            ]

    def get_results(self) -> List[Any]:
        """Return all results from completed sub-tasks."""
        with self._lock:
            return [s["result"] for s in self._queue if s["status"] == "done"]
