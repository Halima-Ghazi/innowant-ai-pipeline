"""
Innowant AI Automation pipeline.

This script implements the technical test workflow described in
`test_technique_ai_project.docx`:

1. Detect a new video dropped in a Google Drive input folder.
2. Notify via Telegram and wait for a mandatory approval.
3. Orchestrate Descript jobs to import and edit the video.
4. Export the final asset and upload it to a Google Drive output folder.
5. Send success or failure notifications via Telegram.

The code is intentionally written as an orchestrator rather than a thin script:
it separates providers, persists state, retries transient HTTP failures, and
supports both real APIs and a `dry-run` mode for demo/testing.QUE 

Notes about Descript:
- Descript's public API docs currently expose import, agent edit and job status.
- A generic binary export endpoint is not clearly documented in the public early
  access docs. Because of that, this script makes the final export URL
  configurable through `DESCRIPT_EXPORT_URL_TEMPLATE`, e.g.
  `https://my-export-service/projects/{project_id}/render.mp4`.
- In `dry-run`, the script simulates the full workflow end-to-end.
"""

from __future__ import annotations

import argparse
import json
import logging
import mimetypes
import os
import ssl
import sys
import time
import uuid
from google.oauth2 import service_account
import google.auth.transport.requests

# Generate a fresh Google Drive access token from the service account file
def generate_drive_token():
    credentials = service_account.Credentials.from_service_account_file(
        "ai-video-automation-491420-d001d086f782.json",
        scopes=["https://www.googleapis.com/auth/drive"]
    )

    # Refresh credentials to obtain a valid access token
    auth_req = google.auth.transport.requests.Request()
    credentials.refresh(auth_req)
    return credentials.token

from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional
from urllib import error, parse, request
from dotenv import load_dotenv

# Load environment variables from .env
load_dotenv()


# Allowed file extensions considered as video inputs
VIDEO_EXTENSIONS = {".mp4", ".mov", ".m4v", ".avi", ".mkv"}


class PipelineError(RuntimeError):
    """Domain-specific exception raised by the orchestrator."""


@dataclass
class AppConfig:
    # General pipeline timing / runtime settings
    poll_interval_seconds: int = 30
    approval_timeout_seconds: int = 1800
    request_timeout_seconds: int = 60
    work_dir: Path = Path("./runtime")
    state_file: Path = Path("./runtime/state.json")
    dry_run: bool = False
    insecure_skip_ssl_verify: bool = False
    ssl_ca_bundle_path: str = ""

    # Google Drive settings
    google_drive_access_token: str = ""
    google_drive_input_folder_id: str = "1X7pOG6ukJAQqjimrq_N-tJZXk0q1mLCw"
    google_drive_output_folder_id: str = "1lHjCqsBuGicAmC-3hdAEHzviFc_YP8wi"

    # Telegram settings
    telegram_bot_token: str = "7929712303:AAGdYPHSzF7qJuE7Qo4yhjPq344V_vhY3Rs"
    telegram_chat_id: str = "8783996166"

    # Descript settings
    descript_api_token: str = "dx_bearer_5bd296d5-caaf-4ddf-bb04-2dcc5f1487be:dx_secret_7f9f71b0-d8bd-4e6a-a43e-3a9adf52e490"
    descript_team_access: str = "none"
    descript_export_url_template: str = ""
    descript_callback_url: str = ""

    # Video edit settings
    hook_duration_seconds: int = 2
    subtitle_style: str = "social-bold"
    output_width: int = 1080
    output_height: int = 1920
    background_music_url: str = ""

    @classmethod
    def from_env(cls) -> "AppConfig":
        # Helper to read a string env var
        def env(name: str, default: str = "") -> str:
            return os.getenv(name, default).strip()

        # Helper to read an integer env var
        def env_int(name: str, default: int) -> int:
            raw = os.getenv(name)
            return int(raw) if raw else default

        # Resolve working directory and state file paths
        work_dir = Path(env("INNOWANT_WORK_DIR", "./runtime")).resolve()
        state_file = Path(env("INNOWANT_STATE_FILE", str(work_dir / "state.json"))).resolve()
        return cls(
            poll_interval_seconds=env_int("POLL_INTERVAL_SECONDS", 30),
            approval_timeout_seconds=env_int("APPROVAL_TIMEOUT_SECONDS", 1800),
            request_timeout_seconds=env_int("REQUEST_TIMEOUT_SECONDS", 60),
            work_dir=work_dir,
            state_file=state_file,
            dry_run=env("DRY_RUN", "false").lower() in {"1", "true", "yes", "on"},
            insecure_skip_ssl_verify=env("INNOWANT_INSECURE_SSL", "false").lower() in {"1", "true", "yes", "on"},
            ssl_ca_bundle_path=env("INNOWANT_SSL_CA_BUNDLE"),

            # Generate Drive token dynamically at startup
            google_drive_access_token=generate_drive_token(),

            # Fixed input/output folders
            google_drive_input_folder_id="1X7pOG6ukJAQqjimrq_N-tJZXk0q1mLCw",
            google_drive_output_folder_id="1lHjCqsBuGicAmC-3hdAEHzviFc_YP8wi",

            # Telegram credentials
            telegram_bot_token="7929712303:AAGdYPHSzF7qJuE7Qo4yhjPq344V_vhY3Rs",
            telegram_chat_id="8783996166",

            # Descript credentials and options
            descript_api_token="dx_bearer_5bd296d5-caaf-4ddf-bb04-2dcc5f1487be:dx_secret_7f9f71b0-d8bd-4e6a-a43e-3a9adf52e490",
            descript_team_access=env("DESCRIPT_TEAM_ACCESS", "none"),
            descript_export_url_template=env("DESCRIPT_EXPORT_URL_TEMPLATE"),
            descript_callback_url=env("DESCRIPT_CALLBACK_URL"),

            # Video output settings
            hook_duration_seconds=env_int("HOOK_DURATION_SECONDS", 2),
            subtitle_style=env("SUBTITLE_STYLE", "social-bold"),
            output_width=env_int("OUTPUT_WIDTH", 1080),
            output_height=env_int("OUTPUT_HEIGHT", 1920),
            background_music_url=env("BACKGROUND_MUSIC_URL"),
        )

    def ensure_dirs(self) -> None:
        # Ensure runtime folders exist before processing
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.state_file.parent.mkdir(parents=True, exist_ok=True)

    def validate_for_watch(self) -> None:
        # Validate mandatory config before starting the watcher
        missing: List[str] = []
        if not self.google_drive_input_folder_id:
            missing.append("GOOGLE_DRIVE_INPUT_FOLDER_ID")
        if not self.google_drive_output_folder_id:
            missing.append("GOOGLE_DRIVE_OUTPUT_FOLDER_ID")
        if not self.telegram_chat_id:
            missing.append("TELEGRAM_CHAT_ID")
        if missing:
            raise PipelineError(f"Missing required configuration: {', '.join(missing)}")

        # In dry-run mode, external API tokens are not required
        if self.dry_run:
            return

        # Validate required API credentials in real mode
        for name, value in (
            ("GOOGLE_DRIVE_ACCESS_TOKEN", self.google_drive_access_token),
            ("TELEGRAM_BOT_TOKEN", self.telegram_bot_token),
            ("DESCRIPT_API_TOKEN", self.descript_api_token),
        ):
            if not value:
                missing.append(name)
        if missing:
            raise PipelineError(f"Missing required configuration: {', '.join(sorted(set(missing)))}")


@dataclass
class DriveFile:
    # Google Drive file metadata used by the pipeline
    file_id: str
    name: str
    mime_type: str
    created_time: str = ""
    web_view_link: str = ""
    web_content_link: str = ""

    @property
    def extension(self) -> str:
        # Return lowercase file extension
        return Path(self.name).suffix.lower()

    @property
    def is_video(self) -> bool:
        # Identify whether the file is a supported video
        return self.extension in VIDEO_EXTENSIONS or self.mime_type.startswith("video/")


@dataclass
class PendingApproval:
    # Track approval state for a detected file
    file_id: str
    file_name: str
    message_id: Optional[int] = None
    status: str = "pending"
    created_at: float = field(default_factory=time.time)


@dataclass
class ProjectResult:
    # Store Descript project and export result
    project_id: str
    project_url: str
    export_url: str
    output_name: str


@dataclass
class PipelineState:
    # Persist watcher state between runs
    seen_file_ids: List[str] = field(default_factory=list)
    telegram_offset: int = 0
    approvals: Dict[str, Dict[str, Any]] = field(default_factory=dict)

    @classmethod
    def load(cls, path: Path) -> "PipelineState":
        # Load saved state from disk if it exists
        if not path.exists():
            return cls()
        raw = json.loads(path.read_text(encoding="utf-8"))
        return cls(
            seen_file_ids=list(raw.get("seen_file_ids", [])),
            telegram_offset=int(raw.get("telegram_offset", 0)),
            approvals=dict(raw.get("approvals", {})),
        )

    def save(self, path: Path) -> None:
        # Save current state to disk
        path.write_text(json.dumps(asdict(self), indent=2), encoding="utf-8")

    def remember_file(self, file_id: str) -> None:
        # Prevent processing the same file twice
        if file_id not in self.seen_file_ids:
            self.seen_file_ids.append(file_id)

    def add_approval(self, approval: PendingApproval) -> None:
        # Save approval request metadata
        self.approvals[approval.file_id] = asdict(approval)

    def mark_approved(self, file_id: str) -> None:
        # Mark a file as approved in state
        if file_id in self.approvals:
            self.approvals[file_id]["status"] = "approved"

    def approval_status(self, file_id: str) -> str:
        # Return current approval status for a file
        record = self.approvals.get(file_id)
        if not record:
            return "unknown"
        return str(record.get("status", "unknown"))


def setup_logging() -> None:
    # Global logging configuration
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )


class HttpClient:
    def __init__(self, timeout_seconds: int, ssl_context: Optional[ssl.SSLContext] = None) -> None:
        self.timeout_seconds = timeout_seconds
        self.ssl_context = ssl_context
        self.logger = logging.getLogger("http")

    def request_json(
        self,
        method: str,
        url: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        json_body: Optional[Dict[str, Any]] = None,
        retries: int = 3,
    ) -> Dict[str, Any]:
        payload = None
        merged_headers = {"Accept": "application/json"}
        if headers:
            merged_headers.update(headers)

        # Encode JSON body when provided
        if json_body is not None:
            payload = json.dumps(json_body).encode("utf-8")
            merged_headers["Content-Type"] = "application/json"

        request_obj = request.Request(url, data=payload, headers=merged_headers, method=method.upper())
        return self._execute_json(request_obj, retries=retries)

    def download_to_file(
        self,
        url: str,
        destination: Path,
        *,
        headers: Optional[Dict[str, str]] = None,
        retries: int = 3,
    ) -> Path:
        # Ensure destination folder exists
        destination.parent.mkdir(parents=True, exist_ok=True)
        request_obj = request.Request(url, headers=headers or {}, method="GET")

        # Retry download on transient errors
        for attempt in range(retries + 1):
            try:
                with request.urlopen(request_obj, timeout=self.timeout_seconds, context=self.ssl_context) as response:
                    destination.write_bytes(response.read())
                    return destination
            except error.HTTPError as exc:
                retry_after = self._retry_after_seconds(exc)
                if exc.code in {408, 425, 429, 500, 502, 503, 504} and attempt < retries:
                    wait_for = retry_after if retry_after is not None else 2 ** attempt
                    self.logger.warning("Retrying file download after HTTP %s in %ss", exc.code, wait_for)
                    time.sleep(wait_for)
                    continue
                raise PipelineError(f"Download failed for {url}: HTTP {exc.code}") from exc
            except error.URLError as exc:
                if attempt < retries:
                    wait_for = 2 ** attempt
                    self.logger.warning("Retrying file download after network error in %ss", wait_for)
                    time.sleep(wait_for)
                    continue
                raise PipelineError(f"Download failed for {url}: {exc.reason}") from exc

        raise PipelineError(f"Download failed for {url}")

    def upload_multipart(
        self,
        url: str,
        metadata: Dict[str, Any],
        file_path: Path,
        *,
        headers: Optional[Dict[str, str]] = None,
        retries: int = 2,
    ) -> Dict[str, Any]:
        # Build multipart body for Google Drive upload
        boundary = f"innowant-{uuid.uuid4().hex}"
        mime_type = mimetypes.guess_type(file_path.name)[0] or "application/octet-stream"
        file_bytes = file_path.read_bytes()
        body = b"".join(
            [
                f"--{boundary}\r\n".encode("utf-8"),
                b"Content-Type: application/json; charset=UTF-8\r\n\r\n",
                json.dumps(metadata).encode("utf-8"),
                b"\r\n",
                f"--{boundary}\r\n".encode("utf-8"),
                f"Content-Type: {mime_type}\r\n\r\n".encode("utf-8"),
                file_bytes,
                b"\r\n",
                f"--{boundary}--\r\n".encode("utf-8"),
            ]
        )
        merged_headers = headers.copy() if headers else {}
        merged_headers["Content-Type"] = f"multipart/related; boundary={boundary}"
        request_obj = request.Request(url, data=body, headers=merged_headers, method="POST")
        return self._execute_json(request_obj, retries=retries)

    def _execute_json(self, request_obj: request.Request, retries: int) -> Dict[str, Any]:
        # Common JSON request executor with retry logic
        for attempt in range(retries + 1):
            try:
                with request.urlopen(request_obj, timeout=self.timeout_seconds, context=self.ssl_context) as response:
                    raw = response.read().decode("utf-8")
                    return json.loads(raw) if raw else {}
            except error.HTTPError as exc:
                raw = exc.read().decode("utf-8", errors="replace")
                retry_after = self._retry_after_seconds(exc)
                if exc.code in {408, 425, 429, 500, 502, 503, 504} and attempt < retries:
                    wait_for = retry_after if retry_after is not None else 2 ** attempt
                    self.logger.warning("Retrying %s %s after HTTP %s in %ss", request_obj.method, request_obj.full_url, exc.code, wait_for)
                    time.sleep(wait_for)
                    continue
                raise PipelineError(f"HTTP {exc.code} for {request_obj.full_url}: {raw}") from exc
            except error.URLError as exc:
                if attempt < retries:
                    wait_for = 2 ** attempt
                    self.logger.warning("Retrying %s %s after network error in %ss", request_obj.method, request_obj.full_url, wait_for)
                    time.sleep(wait_for)
                    continue
                raise PipelineError(f"Network error for {request_obj.full_url}: {exc.reason}") from exc

        raise PipelineError(f"Request failed for {request_obj.full_url}")

    @staticmethod
    def _retry_after_seconds(exc: error.HTTPError) -> Optional[int]:
        # Parse Retry-After header when available
        header = exc.headers.get("Retry-After")
        if not header:
            return None
        try:
            return int(header)
        except ValueError:
            return None


class GoogleDriveClient:
    BASE_URL = "https://www.googleapis.com/drive/v3"
    UPLOAD_URL = "https://www.googleapis.com/upload/drive/v3/files"

    def __init__(self, http: HttpClient, access_token: str, dry_run: bool = False) -> None:
        self.http = http
        self.access_token = access_token
        self.dry_run = dry_run
        self.logger = logging.getLogger("google-drive")

    def list_folder_videos(self, folder_id: str) -> List[DriveFile]:
        # Return a fake file in dry-run mode
        if self.dry_run:
            return [
                DriveFile(
                    file_id="dryrun-video-001",
                    name="podcast_episode.mp4",
                    mime_type="video/mp4",
                    created_time="2026-04-03T11:00:00Z",
                    web_view_link="https://drive.google.com/file/d/dryrun-video-001/view",
                    web_content_link="https://example.com/dryrun/podcast_episode.mp4",
                )
            ]

        # Query all non-trashed files in the input folder
        query = f"'{folder_id}' in parents and trashed=false"
        params = parse.urlencode(
            {
                "q": query,
                "fields": "files(id,name,mimeType,createdTime,webViewLink,webContentLink)",
                "orderBy": "createdTime desc",
                "pageSize": "100",
                "supportsAllDrives": "true",
                "includeItemsFromAllDrives": "true",
            }
        )
        payload = self.http.request_json(
            "GET",
            f"{self.BASE_URL}/files?{params}",
            headers=self._headers(),
        )
        files = []
        for item in payload.get("files", []):
            drive_file = DriveFile(
                file_id=item["id"],
                name=item["name"],
                mime_type=item.get("mimeType", ""),
                created_time=item.get("createdTime", ""),
                web_view_link=item.get("webViewLink", ""),
                web_content_link=item.get("webContentLink", ""),
            )
            # Keep only video files
            if drive_file.is_video:
                files.append(drive_file)
        return files

    def download_file(self, drive_file: DriveFile, destination: Path) -> Path:
        # Simulate download in dry-run mode
        if self.dry_run:
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(b"dry-run-video")
            return destination

        # Download binary file content from Drive
        url = f"{self.BASE_URL}/files/{drive_file.file_id}?alt=media&supportsAllDrives=true"
        return self.http.download_to_file(url, destination, headers=self._headers())

    def upload_file(self, folder_id: str, file_path: Path) -> DriveFile:
        # Simulate upload in dry-run mode
        if self.dry_run:
            return DriveFile(
                file_id="dryrun-output-001",
                name=file_path.name,
                mime_type=mimetypes.guess_type(file_path.name)[0] or "video/mp4",
                web_view_link="https://drive.google.com/file/d/dryrun-output-001/view",
                web_content_link="https://example.com/dryrun/final.mp4",
            )

        # Upload final file to Drive output folder
        url = f"{self.UPLOAD_URL}?uploadType=multipart&supportsAllDrives=true"
        metadata = {"name": file_path.name, "parents": [folder_id]}
        payload = self.http.upload_multipart(url, metadata, file_path, headers=self._headers())
        return DriveFile(
            file_id=payload["id"],
            name=payload.get("name", file_path.name),
            mime_type=payload.get("mimeType", mimetypes.guess_type(file_path.name)[0] or "application/octet-stream"),
            web_view_link=payload.get("webViewLink", ""),
            web_content_link=payload.get("webContentLink", ""),
        )

    def _headers(self) -> Dict[str, str]:
        # Authorization header for Google Drive API
        return {"Authorization": f"Bearer {self.access_token}"}


class TelegramClient:
    def __init__(self, http: HttpClient, bot_token: str, chat_id: str, dry_run: bool = False) -> None:
        self.http = http
        self.bot_token = bot_token
        self.chat_id = chat_id
        self.dry_run = dry_run
        self.logger = logging.getLogger("telegram")

    @property
    def base_url(self) -> str:
        # Base URL for Telegram Bot API
        return f"https://api.telegram.org/bot{self.bot_token}"

    def send_approval_request(self, drive_file: DriveFile) -> int:
        # Send Telegram message asking for manual approval
        text = (
            "Nouveau fichier detecte sur Google Drive.\n\n"
            f"Nom: {drive_file.name}\n"
            f"ID: {drive_file.file_id}\n"
            "Action requise: approuver le lancement du pipeline."
        )
        markup = {
            "inline_keyboard": [
                [{"text": "Approve", "callback_data": f"approve:{drive_file.file_id}"}]
            ]
        }
        payload = {"chat_id": self.chat_id, "text": text, "reply_markup": markup}
        result = self._call("sendMessage", payload)
        return int(result.get("message_id", 0))

    def notify_success(self, file_name: str, output_link: str, project_url: str) -> None:
        # Notify successful end-to-end completion
        text = (
            "Montage termine avec succes.\n\n"
            f"Fichier source: {file_name}\n"
            f"Livrable Drive: {output_link}\n"
            f"Projet Descript: {project_url}"
        )
        self._call("sendMessage", {"chat_id": self.chat_id, "text": text})

    def notify_project_ready(self, file_name: str, project_url: str) -> None:
        # Notify when Descript is done but no export URL is configured
        text = (
            "Montage Descript termine.\n\n"
            f"Fichier source: {file_name}\n"
            f"Projet Descript: {project_url}\n"
            "Export final a effectuer depuis l'interface Descript."
        )
        self._call("sendMessage", {"chat_id": self.chat_id, "text": text})

    def notify_error(self, file_name: str, detail: str) -> None:
        # Notify pipeline failure with error details
        text = (
            "Echec du pipeline.\n\n"
            f"Fichier source: {file_name}\n"
            f"Erreur: {detail}"
        )
        self._call("sendMessage", {"chat_id": self.chat_id, "text": text})

    def wait_for_approval(self, file_id: str, offset: int, timeout_seconds: int) -> int:
        # Auto-approve in dry-run mode
        if self.dry_run:
            self.logger.info("Dry-run approval auto-accepted for %s", file_id)
            return offset

        deadline = time.time() + timeout_seconds
        current_offset = offset

        # Poll Telegram updates until approval or timeout
        while time.time() < deadline:
            updates = self._call(
                "getUpdates",
                 {
                      "offset": current_offset,
                      "timeout": 30,
                     "allowed_updates": ["callback_query", "message"],
                  },
        )  
            for update in updates:
                # Move offset forward to avoid reading same update twice
                current_offset = max(current_offset, int(update["update_id"]) + 1)
                callback = update.get("callback_query")
                if not callback:
                    continue
                data = str(callback.get("data", ""))
                # Approval button detected for this file
                if data == f"approve:{file_id}":
                    self._call(
                        "answerCallbackQuery",
                        {
                            "callback_query_id": callback["id"],
                            "text": "Pipeline approuve. Traitement en cours.",
                        },
                    )
                    return current_offset
            time.sleep(1)

        raise PipelineError(f"Approval timed out for file {file_id}")

    def _call(self, method: str, payload: Dict[str, Any]) -> Dict[str, Any]:
        # Simulate Telegram API responses in dry-run mode
        if self.dry_run:
            self.logger.info("Dry-run Telegram call %s payload=%s", method, payload)
            if method == "sendMessage":
                return {"message_id": 1000}
            if method == "getUpdates":
                return {"result": []}
            return {"ok": True}

        # Real Telegram API call
        result = self.http.request_json("POST", f"{self.base_url}/{method}", json_body=payload)
        if result.get("ok") is False:
            raise PipelineError(f"Telegram API error on {method}: {result}")
        return result.get("result", result)


class DescriptClient:
    BASE_URL = "https://descriptapi.com/v1"

    def __init__(self, http: HttpClient, config: AppConfig) -> None:
        self.http = http
        self.config = config
        self.logger = logging.getLogger("descript")

    def run_pipeline(self, drive_file: DriveFile) -> ProjectResult:
        # Simulate full Descript workflow in dry-run mode
        if self.config.dry_run:
            project_id = "dryrun-project-001"
            return ProjectResult(
                project_id=project_id,
                project_url=f"https://web.descript.com/{project_id}",
                export_url="https://example.com/dryrun/final-vertical.mp4",
                output_name=f"edited_{Path(drive_file.name).stem}.mp4",
            )

        # Descript import requires a downloadable source URL
        if not drive_file.web_content_link:
            raise PipelineError(
                "The Drive source file does not expose a downloadable URL. "
                "Provide a public or signed media URL for Descript import."
            )

        self.logger.info("Sending import job to Descript for %s", drive_file.name)
        import_job = self._post_job(
            "/jobs/import/project_media",
            {
                "project_name": f"Innowant - {Path(drive_file.name).stem}",
                "team_access": self.config.descript_team_access,
                "add_media": {
                    drive_file.name: {
                        # Force a direct Google Drive download URL for import
                        "url": f"https://drive.google.com/uc?export=download&id={drive_file.file_id}",
                    }
                },
                "add_compositions": [{"name": "Main", "clips": [{"media": drive_file.name}]}],
                **({"callback_url": self.config.descript_callback_url} if self.config.descript_callback_url else {}),
            },
        )

        project_id = import_job["project_id"]
        project_url = import_job.get("project_url", f"https://web.descript.com/{project_id}")

        self.logger.info("Descript import job created: %s", import_job)
        self.logger.info("Waiting for Descript import job status: %s", import_job["job_id"])
        self.wait_for_job(import_job["job_id"])

        # Apply automated AI edit once import is completed
        self._apply_agent_edit(project_id, self._build_edit_prompt(drive_file))
        export_url = self._render_export_url(project_id, project_url)
        return ProjectResult(
            project_id=project_id,
            project_url=project_url,
            export_url=export_url,
            output_name=f"edited_{Path(drive_file.name).stem}.mp4",
        )

    def _post_job(self, path: str, body: Dict[str, Any]) -> Dict[str, Any]:
        # Generic helper to create a Descript job
        return self.http.request_json(
            "POST",
            f"{self.BASE_URL}{path}",
            headers=self._headers(),
            json_body=body,
        )

    def _headers(self) -> Dict[str, str]:
        # Authorization header for Descript API
        return {"Authorization": f"Bearer {self.config.descript_api_token}"}

    def _render_export_url(self, project_id: str, project_url: str) -> str:
        # Build final export URL from template if configured
        template = self.config.descript_export_url_template.strip()
        if not template:
            return ""
        return template.format(project_id=project_id, project_url=project_url)

    def _build_edit_prompt(self, drive_file: DriveFile) -> str:
        # Optional instruction when background music is configured
        music_instruction = ""
        if self.config.background_music_url:
            music_instruction = (
                f" Add background music from {self.config.background_music_url} and apply ducking so "
                "music lowers while speech is present."
            )

        # Build the AI editing prompt sent to Descript
        return (
            f"Edit the project created from {drive_file.name}. Create a vertical social video at "
            f"{self.config.output_width}x{self.config.output_height}. Add a compelling "
            f"{self.config.hook_duration_seconds}-second opening hook. Use intelligent multi-camera "
            "switching between the two camera angles to keep the pacing dynamic. Remove filler words, "
            "hesitations, obvious mistakes, and long silences. Apply consistent color correction across "
            "both angles. Add burned-in synchronized captions suitable for social media using a "
            f"{self.config.subtitle_style} subtitle style.{music_instruction}"
        )

    def _apply_agent_edit(self, project_id: str, prompt: str) -> None:
        # Launch AI editing job on the imported project
        job = self._post_job(
            "/jobs/agent",
            {
                "project_id": project_id,
                "prompt": prompt,
                **({"callback_url": self.config.descript_callback_url} if self.config.descript_callback_url else {}),
            },
        )
        self.wait_for_job(job["job_id"])

    def wait_for_job(self, job_id: str, timeout_seconds: int = 1800) -> Dict[str, Any]:
        # Simulate successful job completion in dry-run mode
        if self.config.dry_run:
            return {"id": job_id, "status": "succeeded"}

        deadline = time.time() + timeout_seconds
        while time.time() < deadline:
            payload = self.http.request_json(
                "GET",
                f"{self.BASE_URL}/jobs/{job_id}",
                headers=self._headers(),
            )

            # Read both job_state and nested result status
            job_state = str(payload.get("job_state", "")).lower()
            result_status = str(payload.get("result", {}).get("status", "")).lower()
            self.logger.info(
                "Descript job %s state: %s result: %s",
                job_id,
                job_state or "<empty>",
                result_status or "<empty>",
            )

            # Accepted success/failure terminal values
            terminal_success_states = {"stopped", "completed", "complete", "done", "finished", "success", "succeeded"}
            terminal_success_results = {"success", "succeeded", "completed", "complete", "done", ""}
            terminal_failure_states = {"failed", "error", "cancelled", "canceled"}
            terminal_failure_results = {"failed", "error", "cancelled", "canceled"}

            # Stop when Descript reports success
            if job_state in terminal_success_states and result_status in terminal_success_results:
                return payload

            # Stop immediately on failure
            if job_state in terminal_failure_states or result_status in terminal_failure_results:
                raise PipelineError(f"Descript job {job_id} failed: {payload}")

            # Poll every 10 seconds
            time.sleep(10)

        raise PipelineError(f"Timeout while waiting for Descript job {job_id}")


class InnowantPipeline:
    def __init__(
        self,
        config: AppConfig,
        state: PipelineState,
        drive: GoogleDriveClient,
        telegram: TelegramClient,
        descript: DescriptClient,
        http: HttpClient,
    ) -> None:
        self.config = config
        self.state = state
        self.drive = drive
        self.telegram = telegram
        self.descript = descript
        self.http = http
        self.logger = logging.getLogger("pipeline")

    def watch(self) -> None:
        # Infinite loop mode: continuously watch Drive for new files
        self.config.validate_for_watch()
        while True:
            try:
                self.process_next_available_file()
            except KeyboardInterrupt:
                raise
            except Exception as exc:
                self.logger.exception("Watch loop error: %s", exc)
            time.sleep(self.config.poll_interval_seconds)

    def process_next_available_file(self) -> bool:
        # Fetch candidate videos from the input folder
        candidates = self.drive.list_folder_videos(self.config.google_drive_input_folder_id)
        for drive_file in candidates:
            # Skip files already processed before
            if drive_file.file_id in self.state.seen_file_ids:
                continue
            self.process_file(drive_file)
            return True
        self.logger.info("No new source file detected.")
        return False

    def process_file(self, drive_file: DriveFile) -> None:
        # Main workflow for a single file
        self.logger.info("Starting workflow for %s (%s)", drive_file.name, drive_file.file_id)
        self.state.remember_file(drive_file.file_id)

        # Ask Telegram approval before launching Descript
        approval = PendingApproval(file_id=drive_file.file_id, file_name=drive_file.name)
        approval.message_id = self.telegram.send_approval_request(drive_file)
        self.state.add_approval(approval)
        self._save_state()

        try:
            # Wait for user approval on Telegram
            self.state.telegram_offset = self.telegram.wait_for_approval(
                drive_file.file_id,
                self.state.telegram_offset,
                self.config.approval_timeout_seconds,
            )
            self.state.mark_approved(drive_file.file_id)
            self._save_state()

            # Run the Descript editing workflow
            project = self.descript.run_pipeline(drive_file)

            # If export URL exists, download final render and upload to Drive
            if self.config.descript_export_url_template:
                exported_path = self._download_export(project)
                uploaded = self.drive.upload_file(self.config.google_drive_output_folder_id, exported_path)
                self.telegram.notify_success(
                    drive_file.name,
                    uploaded.web_view_link or uploaded.web_content_link or uploaded.file_id,
                    project.project_url,
                )
            else:
                # Otherwise notify that manual export is required
                self.telegram.notify_project_ready(drive_file.name, project.project_url)
            self.logger.info("Workflow completed for %s", drive_file.name)
        except Exception as exc:
            # Send Telegram failure notification and re-raise
            self.telegram.notify_error(drive_file.name, str(exc))
            raise
        finally:
            # Always persist latest state
            self._save_state()

    def _download_export(self, project: ProjectResult) -> Path:
        # Download final exported video from Descript/export service
        destination = self.config.work_dir / project.output_name
        if self.config.dry_run:
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(b"dry-run-final-video")
            return destination
        return self.http.download_to_file(project.export_url, destination)

    def _save_state(self) -> None:
        # Save pipeline state to disk
        self.state.save(self.config.state_file)


def build_app() -> InnowantPipeline:
    # Build and wire all app dependencies together
    config = AppConfig.from_env()
    config.ensure_dirs()
    state = PipelineState.load(config.state_file)

    ssl_context: Optional[ssl.SSLContext] = None
    if config.insecure_skip_ssl_verify:
        # Disable SSL verification if explicitly requested
        ssl_context = ssl._create_unverified_context()
    elif config.ssl_ca_bundle_path:
        # Use custom CA bundle if provided
        ssl_context = ssl.create_default_context(cafile=config.ssl_ca_bundle_path)

    http = HttpClient(timeout_seconds=config.request_timeout_seconds, ssl_context=ssl_context)
    drive = GoogleDriveClient(http, config.google_drive_access_token, dry_run=config.dry_run)
    telegram = TelegramClient(http, config.telegram_bot_token, config.telegram_chat_id, dry_run=config.dry_run)
    descript = DescriptClient(http, config)
    return InnowantPipeline(config, state, drive, telegram, descript, http)


def parse_args(argv: Iterable[str]) -> argparse.Namespace:
    # Define CLI commands
    parser = argparse.ArgumentParser(description="Innowant AI video automation pipeline")
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("watch", help="Poll Google Drive and process new files")
    subparsers.add_parser("run-once", help="Process at most one newly detected file")
    subparsers.add_parser("print-config", help="Print the resolved configuration")

    return parser.parse_args(list(argv))


def main(argv: Optional[Iterable[str]] = None) -> int:
    # Entry point of the application
    setup_logging()
    args = parse_args(argv or sys.argv[1:])
    app = build_app()

    if args.command == "print-config":
        # Print config safely by masking sensitive tokens
        printable = asdict(app.config)
        printable["google_drive_access_token"] = "***" if printable["google_drive_access_token"] else ""
        printable["telegram_bot_token"] = "***" if printable["telegram_bot_token"] else ""
        printable["descript_api_token"] = "***" if printable["descript_api_token"] else ""
        printable["work_dir"] = str(app.config.work_dir)
        printable["state_file"] = str(app.config.state_file)
        print(json.dumps(printable, indent=2))
        return 0

    try:
        if args.command == "watch":
            app.watch()
        elif args.command == "run-once":
            app.config.validate_for_watch()
            app.process_next_available_file()
        else:
            raise PipelineError(f"Unknown command: {args.command}")
    except KeyboardInterrupt:
        logging.getLogger("main").info("Interrupted by user.")
        return 130
    except Exception as exc:
        logging.getLogger("main").exception("Fatal error: %s", exc)
        return 1

    return 0


if __name__ == "__main__":
    # Exit process with returned status code
    raise SystemExit(main())