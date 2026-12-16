#!/usr/bin/env python3
"""Multi-threaded HTTP backend with configurable sleep for load testing."""
import http.server
import socketserver
import time
import json
import os
import random
import threading

SLEEP_MIN = float(os.getenv("SLEEP_MIN", os.getenv("SLEEP_TIME", "0.1")))
SLEEP_MAX = float(os.getenv("SLEEP_MAX", str(SLEEP_MIN)))
PORT = int(os.getenv("PORT", "9999"))

STATS_LOCK = threading.Lock()
ACTIVE_REQUESTS = 0
MAX_ACTIVE_REQUESTS = 0
TOTAL_STARTED = 0
TOTAL_COMPLETED = 0


def reset_stats():
    global ACTIVE_REQUESTS, MAX_ACTIVE_REQUESTS, TOTAL_STARTED, TOTAL_COMPLETED
    with STATS_LOCK:
        ACTIVE_REQUESTS = 0
        MAX_ACTIVE_REQUESTS = 0
        TOTAL_STARTED = 0
        TOTAL_COMPLETED = 0


def begin_request():
    global ACTIVE_REQUESTS, MAX_ACTIVE_REQUESTS, TOTAL_STARTED
    with STATS_LOCK:
        ACTIVE_REQUESTS += 1
        TOTAL_STARTED += 1
        if ACTIVE_REQUESTS > MAX_ACTIVE_REQUESTS:
            MAX_ACTIVE_REQUESTS = ACTIVE_REQUESTS


def end_request():
    global ACTIVE_REQUESTS, TOTAL_COMPLETED
    with STATS_LOCK:
        ACTIVE_REQUESTS = max(0, ACTIVE_REQUESTS - 1)
        TOTAL_COMPLETED += 1


def current_stats():
    with STATS_LOCK:
        return {
            "active": ACTIVE_REQUESTS,
            "max_active": MAX_ACTIVE_REQUESTS,
            "total_started": TOTAL_STARTED,
            "total_completed": TOTAL_COMPLETED,
            "sleep_min": SLEEP_MIN,
            "sleep_max": SLEEP_MAX,
        }


class SleepHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'  # Enable keep-alive

    def _write_json(self, status, response):
        body = json.dumps(response).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", len(body))
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path.startswith("/_stats"):
            self._write_json(200, current_stats())
            return
        if self.path.startswith("/_reset_stats"):
            reset_stats()
            self._write_json(200, current_stats())
            return

        begin_request()
        try:
            self._handle_get()
        finally:
            end_request()

    def _handle_get(self):
        if SLEEP_MIN >= SLEEP_MAX:
            actual_sleep = SLEEP_MIN
        else:
            actual_sleep = random.uniform(SLEEP_MIN, SLEEP_MAX)

        if actual_sleep > 0:
            time.sleep(actual_sleep)

        response = {
            "success": True,
            "message": f"Request processed after {actual_sleep:.4f}s sleep",
            "path": self.path,
            "sleep_time": round(actual_sleep, 4),
            "backend_active": current_stats()["active"],
            "backend_max_active": current_stats()["max_active"],
        }
        self._write_json(200, response)

    def do_POST(self):
        import hashlib
        content_length = int(self.headers.get("Content-Length", 0))
        raw_body = self.rfile.read(content_length) if content_length > 0 else b""

        begin_request()
        try:
            self._handle_post(raw_body, hashlib)
        finally:
            end_request()

    def _handle_post(self, raw_body, hashlib):
        if SLEEP_MIN >= SLEEP_MAX:
            actual_sleep = SLEEP_MIN
        else:
            actual_sleep = random.uniform(SLEEP_MIN, SLEEP_MAX)

        if actual_sleep > 0:
            time.sleep(actual_sleep)

        body_md5 = hashlib.md5(raw_body).hexdigest() if raw_body else ""
        file_md5 = self._extract_file_md5(raw_body)

        response = {
            "success": True,
            "message": f"Request processed after {actual_sleep:.4f}s sleep",
            "method": self.command,
            "path": self.path,
            "content_type": self.headers.get("Content-Type", ""),
            "body_size": len(raw_body),
            "body_md5": body_md5,
            "file_md5": file_md5,
            "sleep_time": round(actual_sleep, 4),
            "backend_active": current_stats()["active"],
            "backend_max_active": current_stats()["max_active"],
        }
        self._write_json(200, response)

    do_PUT = do_POST

    def _extract_file_md5(self, raw_body):
        """Extract file content from multipart body and compute MD5."""
        import hashlib
        content_type = self.headers.get("Content-Type", "")
        if "multipart/form-data" not in content_type:
            return ""
        try:
            boundary = content_type.split("boundary=")[1].strip()
            parts = raw_body.split(("--" + boundary).encode())
            for part in parts:
                if b"filename=" in part:
                    # File content starts after \r\n\r\n
                    header_end = part.find(b"\r\n\r\n")
                    if header_end != -1:
                        file_data = part[header_end + 4:]
                        # Remove trailing \r\n
                        if file_data.endswith(b"\r\n"):
                            file_data = file_data[:-2]
                        return hashlib.md5(file_data).hexdigest()
        except Exception:
            pass
        return ""

    def log_message(self, format, *args):
        pass

class ThreadedHTTPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True
    daemon_threads = True
    # Increase thread limit for high throughput
    max_threads = 1000

if __name__ == "__main__":
    print(f"Multi-threaded backend starting on port {PORT}, sleep=[{SLEEP_MIN}s, {SLEEP_MAX}s]")
    with ThreadedHTTPServer(("", PORT), SleepHandler) as httpd:
        httpd.serve_forever()
