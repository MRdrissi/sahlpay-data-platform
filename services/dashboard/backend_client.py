"""Minimal client of the backend REST API (US-30/US-31), for the
Simulator page. The backend stays the only judge of the business
rules: its 400/404/409/422 answers are shown as they are."""

import json
import os
import urllib.error
import urllib.request


class BackendError(Exception):
    def __init__(self, status: int | None, detail: str):
        super().__init__(detail)
        self.status = status
        self.detail = detail


class BackendClient:

    def __init__(self, base_url: str | None = None, timeout: float = 5):
        self.base_url = (
            base_url or os.environ.get("DASHBOARD_BACKEND_URL", "http://localhost:8000")
        ).rstrip("/")
        self.timeout = timeout

    def _call(self, method: str, path: str, body=None):
        request = urllib.request.Request(
            self.base_url + path,
            method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                return json.loads(response.read())
        except urllib.error.HTTPError as exc:
            raise BackendError(exc.code, _detail(exc.read())) from exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise BackendError(None, f"Backend unreachable ({self.base_url})") from exc

    def health(self) -> dict:
        try:
            return self._call("GET", "/health")
        except BackendError as exc:
            if exc.status == 503:  # body still describes the dependencies
                return {"status": "error", "detail": exc.detail}
            raise

    def merchants(self, limit: int = 500) -> list[dict]:
        return self._call("GET", f"/merchants?limit={limit}&offset=0")["items"]

    def create_transaction(self, data: dict) -> dict:
        return self._call("POST", "/transactions", data)

    def change_status(self, tx_id: str, status: str) -> dict:
        return self._call("POST", f"/transactions/{tx_id}/status", {"status": status})


def _detail(raw: bytes) -> str:
    try:
        detail = json.loads(raw).get("detail")
    except (ValueError, AttributeError):
        return raw.decode(errors="replace")[:200]
    if isinstance(detail, list):  # FastAPI 422: list of field errors
        return "; ".join(
            f"{'.'.join(str(p) for p in item.get('loc', [])[1:])}: {item.get('msg')}"
            for item in detail
        )
    return str(detail)
