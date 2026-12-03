"""Serve the RCA dashboard and the dummy scenario.

    python dashboard/server.py
    Open http://127.0.0.1:8765
"""

from __future__ import annotations

import json
import sys
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DASH = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from dashboard.flink_deploy import DeployError, approve, connection, live_board, start, status
from producer.scenario import build_scenario

SCENARIO = build_scenario()


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(DASH), **kwargs)

    def end_headers(self) -> None:
        self.send_header("Cache-Control", "no-store")
        super().end_headers()

    def _json(self, code: int, payload: dict) -> None:
        body = json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        if path == "/api/scenario":
            self._json(200, SCENARIO)
            return
        if path == "/api/live":
            self._json(200, live_board())
            return
        if path == "/api/connection":
            self._json(200, connection())
            return
        if path == "/api/deploy":
            self._json(200, status())
            return
        if path == "/":
            self.path = "/index.html"
        return super().do_GET()

    def _body(self) -> dict | None:
        length = int(self.headers.get("Content-Length", "0") or "0")
        raw = self.rfile.read(length) if length else b""
        try:
            payload = json.loads(raw.decode() or "{}")
        except json.JSONDecodeError:
            self._json(400, {"error": "expected JSON"})
            return None
        return payload if isinstance(payload, dict) else {}

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        if path == "/api/approve":
            body = self._body()
            if body is None:
                return
            try:
                row = approve(
                    str(body.get("deploy_id") or ""),
                    str(body.get("author") or ""),
                    str(body.get("action") or ""),
                )
            except DeployError as exc:
                self._json(400, {"error": str(exc)})
                return
            self._json(200, {"ok": True, "approval": row})
            return
        if path != "/api/deploy":
            self._json(404, {"error": "not found"})
            return
        body = self._body()
        if body is None:
            return
        try:
            start(body, mode=str(body.get("mode") or "deploy"))
        except DeployError as exc:
            self._json(400, {"error": str(exc), **status()})
            return
        self._json(202, status())

    def log_message(self, fmt: str, *args) -> None:
        if args and str(args[0]).startswith("GET /api/"):
            return
        super().log_message(fmt, *args)


def main() -> None:
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8765
    server = ThreadingHTTPServer(("127.0.0.1", port), partial(Handler))
    print(f"RCA dashboard  http://127.0.0.1:{port}")
    server.serve_forever()


if __name__ == "__main__":
    main()
