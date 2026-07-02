"""
Leader uploader.

Responsibilities:
- Aggregate all sub-task results.
- Request upload quota from the Controller.
- Upload processed data to Google Drive using the access token.
- Submit file ID + checksum back to the Controller for verification.
"""
import hashlib
import json
import httpx
import tempfile
import os
from app.core.state import state


def _compute_checksum(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def upload_results(results: list):
    """Full upload flow: quota -> upload -> verify."""
    controller_url = state.controller_url
    if not controller_url:
        print("[Uploader] No controller URL. Cannot upload.")
        return

    # Serialise results
    payload_bytes = json.dumps(results, default=str).encode("utf-8")
    size = len(payload_bytes)
    checksum = _compute_checksum(payload_bytes)

    # 1. Request quota
    print(f"[Uploader] Requesting upload quota ({size} bytes)...")
    try:
        r = httpx.post(
            f"{controller_url}/api/tasks/quota",
            json={
                "group_id": state.group_id,
                "group_token": state.group_token,
                "estimated_size_bytes": size,
            },
            timeout=15,
        )
        r.raise_for_status()
        quota = r.json()
    except Exception as e:
        print(f"[Uploader] Quota request failed: {e}")
        return

    if quota.get("status") != "approved":
        print(f"[Uploader] Quota denied: {quota}")
        return

    drive_creds = quota.get("credentials", {})
    folder_path = quota.get("folder_path", "tasks/")
    drive_id = quota.get("drive_id")
    print(f"[Uploader] Quota approved. Drive: {drive_id}, Folder: {folder_path}")

    # 2. Upload to Google Drive using the provided access token (no refresh token)
    access_token = drive_creds.get("access_token")
    if not access_token:
        print("[Uploader] No access token provided. Cannot upload.")
        return

    file_name = f"{state.task_id}_results.json"
    drive_file_id = _upload_to_drive(payload_bytes, file_name, access_token, folder_path)
    if not drive_file_id:
        print("[Uploader] Upload failed.")
        return

    print(f"[Uploader] Upload complete. File ID: {drive_file_id}")

    # 3. Verify with Controller
    try:
        v = httpx.post(
            f"{controller_url}/api/tasks/upload/verify",
            json={
                "group_id": state.group_id,
                "group_token": state.group_token,
                "drive_file_id": drive_file_id,
                "checksum": checksum,
                "task_id": state.task_id,
            },
            timeout=15,
        )
        v.raise_for_status()
        print(f"[Uploader] Verification response: {v.json()}")
    except Exception as e:
        print(f"[Uploader] Verification failed: {e}")


def _upload_to_drive(data: bytes, filename: str, access_token: str, folder_path: str) -> str | None:
    """
    Upload a file to Google Drive using the resumable upload API.
    Returns the Drive file ID on success, None on failure.
    """
    try:
        headers = {"Authorization": f"Bearer {access_token}"}

        # Write to a temp file to stream it
        with tempfile.NamedTemporaryFile(delete=False, suffix=".json") as tmp:
            tmp.write(data)
            tmp_path = tmp.name

        metadata = json.dumps({"name": filename, "parents": []})

        with open(tmp_path, "rb") as f:
            resp = httpx.post(
                "https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart",
                headers={**headers, "Content-Type": "multipart/related; boundary=boundary"},
                content=(
                    b"--boundary\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n"
                    + metadata.encode()
                    + b"\r\n--boundary\r\nContent-Type: application/json\r\n\r\n"
                    + data
                    + b"\r\n--boundary--"
                ),
                timeout=60,
            )
            resp.raise_for_status()
            return resp.json().get("id")
    except Exception as e:
        print(f"[Uploader] Drive upload error: {e}")
        return None
    finally:
        if "tmp_path" in dir() and os.path.exists(tmp_path):
            os.unlink(tmp_path)
