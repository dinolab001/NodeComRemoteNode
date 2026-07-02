"""
Task Runner (Thread 2 — both Leader and Worker).

Responsibilities:
- Clone the task program from its GitHub repo.
- Execute the Initialization phase (once, on all nodes).
- For leaders: call the task's `get_subtasks()` to populate the queue,
  then optionally run subtasks locally if in hybrid mode.
- For workers: wait for signal from ws_client, then execute subtasks
  via `execute_subtask()` called by the client.

Task Program Interface (what the task Python file must expose):
  def init():
      \"\"\"Run once. Install dependencies, download assets, etc.\"\"\"

  def get_subtasks(tcb: dict) -> list[dict]:
      \"\"\"Leader only. Return list of sub-task parameter dicts.\"\"\"

  def run_subtask(params: dict) -> any:
      \"\"\"Execute one sub-task. Returns the result.\"\"\"
"""
import os
import sys
import threading
import importlib.util
import subprocess
from app.core.state import state

# Event to signal that the task program is ready to run (workers wait on this)
_task_ready_event = threading.Event()
_task_module = None  # The loaded task module


def signal_task_ready():
    """Called by ws_client when the leader has sent the task program details."""
    _task_ready_event.set()


def _clone_repo(repo_url: str, dest: str = "/tmp/task_program"):
    """Clone or update the task GitHub repo."""
    if os.path.exists(dest):
        subprocess.run(["git", "-C", dest, "pull"], check=True)
    else:
        subprocess.run(["git", "clone", repo_url, dest], check=True)
    return dest


def _load_task_module(repo_path: str):
    """Load the task program's main.py as a Python module."""
    global _task_module
    task_file = os.path.join(repo_path, "main.py")
    if not os.path.exists(task_file):
        raise FileNotFoundError(f"Task program has no main.py at {task_file}")

    spec = importlib.util.spec_from_file_location("task_program", task_file)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["task_program"] = mod
    spec.loader.exec_module(mod)
    _task_module = mod
    print("[TaskRunner] Task program loaded.")
    return mod


def execute_subtask(subtask_id: str, params: dict):
    """
    Execute a single sub-task using the task program's run_subtask().
    Called by ws_client for workers, and directly by the leader in hybrid mode.
    """
    global _task_module
    if _task_module is None:
        raise RuntimeError("Task module not loaded yet.")
    if not hasattr(_task_module, "run_subtask"):
        raise AttributeError("Task program missing run_subtask(params) function.")
    print(f"[TaskRunner] Executing sub-task {subtask_id}: {params}")
    result = _task_module.run_subtask(params)
    state.update(subtasks_completed=state.subtasks_completed + 1)
    return result


def run_task_leader():
    """
    Leader task runner:
    1. Clone repo, load module, run init(), call get_subtasks() to populate queue.
    2. Start serving workers via ws_server.
    3. In hybrid mode, also run subtasks locally.
    """
    from app.server.ws_server import queue_manager

    repo_url = state.github_repo_url
    if not repo_url:
        print("[TaskRunner] No GitHub repo URL. Aborting.")
        return

    repo_path = _clone_repo(repo_url)
    mod = _load_task_module(repo_path)

    print("[TaskRunner] Running initialization phase...")
    if hasattr(mod, "init"):
        mod.init()

    print("[TaskRunner] Generating sub-task queue...")
    if not hasattr(mod, "get_subtasks"):
        raise AttributeError("Task program missing get_subtasks(tcb) function.")
    subtasks = mod.get_subtasks(state.tcb)
    queue_manager.populate(subtasks)

    # Merge task-specific TCB params from the task program
    if hasattr(mod, "get_tcb_params"):
        task_params = mod.get_tcb_params()
        merged_tcb = {**state.tcb, **task_params}
        state.update(tcb=merged_tcb)

    # Hybrid mode: if few or no workers, also run subtasks locally
    print("[TaskRunner] Entering hybrid execution mode (leader also executes subtasks)...")
    while not queue_manager.all_done():
        stcb = queue_manager.assign_next(worker_id=f"leader:{state.sub}")
        if stcb:
            result = execute_subtask(stcb["subtask_id"], stcb["params"])
            queue_manager.mark_done(stcb["subtask_id"], f"leader:{state.sub}", result)
        else:
            # Workers are handling remaining tasks, wait
            import time
            time.sleep(1)

    print("[TaskRunner] All sub-tasks complete. Triggering upload flow.")
    from app.leader.uploader import upload_results
    upload_results(queue_manager.get_results())


def run_task_worker():
    """
    Worker task runner:
    1. Wait for task_ready signal from ws_client.
    2. Clone repo, load module, run init().
    3. Sub-task execution is driven by ws_client calling execute_subtask().
    """
    print("[TaskRunner] Worker waiting for task program signal...")
    _task_ready_event.wait()

    repo_url = state.github_repo_url
    if not repo_url:
        print("[TaskRunner] No task repo URL received. Aborting.")
        return

    repo_path = _clone_repo(repo_url)
    mod = _load_task_module(repo_path)

    print("[TaskRunner] Running initialization phase...")
    if hasattr(mod, "init"):
        mod.init()

    print("[TaskRunner] Initialization complete. Ready to execute sub-tasks.")
    # Sub-task execution is now driven externally by ws_client
