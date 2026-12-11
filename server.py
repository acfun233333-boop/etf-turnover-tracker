#!/usr/bin/env python3
"""Local web server for 汪汪队ETF跟踪器 (Fixed Edition).

Serves the dashboard and provides:
  - GET  /api/snapshot     Latest snapshot JSON
  - GET  /api/sync-status  Current sync progress & logs
  - POST /api/sync         Trigger incremental official SSE/SZSE + K-line sync
  - Background auto-sync scheduler (keeps charts & baselines fresh automatically)
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import mimetypes
import pathlib
import threading
import time
import urllib.parse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from update_data import BASE_DIR, BJ_TZ, SNAPSHOT_JSON_PATH, bj_now, run_update

mimetypes.add_type("application/javascript; charset=utf-8", ".js")
mimetypes.add_type("text/html; charset=utf-8", ".html")
mimetypes.add_type("application/json; charset=utf-8", ".json")


class SyncManager:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.running = False
        self.started_at: str | None = None
        self.finished_at: str | None = None
        self.last_error: str | None = None
        self.logs: list[str] = []

    def _append_log(self, msg: str) -> None:
        stamp = bj_now().strftime("%H:%M:%S")
        line = f"[{stamp}] {msg}"
        print(line, flush=True)
        with self._lock:
            self.logs.append(line)
            if len(self.logs) > 40:
                self.logs = self.logs[-40:]

    def trigger(self, reason: str = "manual") -> bool:
        with self._lock:
            if self.running:
                return False
            self.running = True
            self.started_at = bj_now().strftime("%Y-%m-%d %H:%M:%S")
            self.last_error = None
            self.logs = []
        t = threading.Thread(target=self._worker, args=(reason,), daemon=True)
        t.start()
        return True

    def _worker(self, reason: str) -> None:
        self._append_log(f"触发全量同步 ({reason})")
        try:
            run_update(log=self._append_log)
        except Exception as exc:
            with self._lock:
                self.last_error = str(exc)
            self._append_log(f"同步失败: {exc}")
        finally:
            with self._lock:
                self.running = False
                self.finished_at = bj_now().strftime("%Y-%m-%d %H:%M:%S")

    def status(self) -> dict[str, Any]:
        meta: dict[str, Any] = {}
        if SNAPSHOT_JSON_PATH.exists():
            try:
                snap = json.loads(SNAPSHOT_JSON_PATH.read_text(encoding="utf-8"))
                meta = {
                    "generated_at": snap.get("generated_at"),
                    "trade_date": snap.get("trade_date"),
                    "latest_share_date": snap.get("latest_share_date"),
                    "prev_share_date": snap.get("prev_share_date"),
                    "share_days": len(snap.get("shares_history") or {}),
                }
            except Exception:
                pass
        with self._lock:
            return {
                "running": self.running,
                "started_at": self.started_at,
                "finished_at": self.finished_at,
                "last_error": self.last_error,
                "logs": list(self.logs),
                "meta": meta,
            }


SYNC = SyncManager()


def auto_sync_loop() -> None:
    """Keep snapshot & official exchange share charts fresh automatically."""
    time.sleep(3)
    while True:
        try:
            need_sync = False
            reason = ""
            if not SNAPSHOT_JSON_PATH.exists():
                need_sync = True
                reason = "initial"
            else:
                snap = json.loads(SNAPSHOT_JSON_PATH.read_text(encoding="utf-8"))
                gen_str = snap.get("generated_at", "")
                now = bj_now()
                try:
                    gen_dt = dt.datetime.strptime(gen_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=BJ_TZ)
                except ValueError:
                    gen_dt = now - dt.timedelta(days=2)

                today_str = now.strftime("%Y-%m-%d")
                gen_day = gen_dt.strftime("%Y-%m-%d")
                hhmm = now.hour * 60 + now.minute

                # Auto-refresh on weekdays:
                # 1) After 09:05 if snapshot wasn't updated today (pulls previous trading day's exchange shares)
                # 2) After 15:20 if snapshot was updated before 15:20 today (pulls final close & tail ratio)
                # 3) After 20:30 if latest_share_date < today (SSE/SZSE sometimes publish T shares in evening)
                if now.weekday() < 5:
                    if hhmm >= 9 * 60 + 5 and gen_day != today_str:
                        need_sync = True
                        reason = "daily-morning"
                    elif hhmm >= 15 * 60 + 20 and (gen_day != today_str or gen_dt.hour * 60 + gen_dt.minute < 15 * 60 + 20):
                        need_sync = True
                        reason = "post-close"
                    elif hhmm >= 20 * 60 + 30 and snap.get("latest_share_date", "") < now.strftime("%Y%m%d") and (now - gen_dt).total_seconds() > 3600:
                        need_sync = True
                        reason = "evening-shares"
            if need_sync:
                SYNC.trigger(reason)
        except Exception as exc:
            print(f"[auto-sync] check error: {exc}", flush=True)
        time.sleep(600)  # check every 10 minutes


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args: Any) -> None:
        # Quiet static polling logs
        if args and "/api/sync-status" in str(args[0]):
            return
        super().log_message(fmt, *args)

    def _send_bytes(self, body: bytes, content_type: str, status: int = 200, no_cache: bool = False) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        if no_cache:
            self.send_header("Cache-Control", "no-store, no-cache, must-revalidate")
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, obj: Any, status: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self._send_bytes(body, "application/json; charset=utf-8", status=status, no_cache=True)

    def do_GET(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path

        if path == "/api/snapshot":
            if not SNAPSHOT_JSON_PATH.exists():
                self._send_json({"error": "snapshot not ready"}, status=HTTPStatus.SERVICE_UNAVAILABLE)
                return
            raw = SNAPSHOT_JSON_PATH.read_bytes()
            self._send_bytes(raw, "application/json; charset=utf-8", no_cache=True)
            return

        if path == "/api/sync-status":
            self._send_json(SYNC.status())
            return

        if path in ("/", ""):
            rel = "index.html"
        else:
            rel = path.lstrip("/")

        target = (BASE_DIR / rel).resolve()
        if not str(target).startswith(str(BASE_DIR.resolve())) or not target.is_file():
            self._send_bytes(b"Not Found", "text/plain; charset=utf-8", status=404)
            return

        ctype, _ = mimetypes.guess_type(str(target))
        if not ctype:
            ctype = "application/octet-stream"
        if ctype.startswith("text/") and "charset" not in ctype:
            ctype += "; charset=utf-8"
        no_cache = rel.startswith("data/") or rel == "index.html"
        self._send_bytes(target.read_bytes(), ctype, no_cache=no_cache)

    def do_POST(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        if parsed.path == "/api/sync":
            started = SYNC.trigger("manual-ui")
            self._send_json({"started": started, "status": SYNC.status()})
            return
        self._send_json({"error": "Not Found"}, status=404)


def main() -> None:
    parser = argparse.ArgumentParser(description="汪汪队ETF跟踪器 本地服务")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8788)
    args = parser.parse_args()

    threading.Thread(target=auto_sync_loop, daemon=True).start()

    server = ThreadingHTTPServer((args.host, args.port), Handler)
    url = f"http://{args.host}:{args.port}/"
    print(f"汪汪队ETF跟踪器（修复版）已启动: {url}", flush=True)
    print("按 Ctrl+C 停止服务。", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n服务已停止。")


if __name__ == "__main__":
    main()
