#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
排障网页后端（标准库实现，无第三方依赖）。

职责：
  - 拉起/重拉/强杀本地控台 ELF（buggy / steady 两种模式）。
  - 透派单、放行、查询等 UNIX socket 命令给控台。
  - 汇总控台状态、各槽位子进程状态、合格单，供前端轮询展示。
  - 提供静态排障页面。
所有对样例产物的读取都在独立 data 目录内，Python 以 -I 隔离运行。
"""
import json
import os
import shutil
import signal
import socket
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN_DIR = os.path.join(ROOT, "bin")
CONSOLE_BIN = os.path.join(BIN_DIR, "aging_console")
WORKER_BIN = os.path.join(BIN_DIR, "slot_worker")
DATA_DIR = os.environ.get("AGING_DATA_DIR", os.path.join(ROOT, "data"))
STATIC_DIR = os.path.join(ROOT, "web", "static")
SOCK_PATH = os.path.join(DATA_DIR, "console.sock")

_proc_lock = threading.Lock()
_proc = None  # subprocess.Popen 控台句柄
_mode = None


def _ensure_dirs():
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(os.path.join(DATA_DIR, "reports"), exist_ok=True)


def console_pid():
    with _proc_lock:
        return _proc.pid if _proc and _proc.poll() is None else None


def start_console(mode):
    """启动（或重启）控台。返回 (ok, info)。"""
    global _proc, _mode
    if mode not in ("buggy", "steady"):
        return False, "mode 必须是 buggy 或 steady"
    _ensure_dirs()
    with _proc_lock:
        if _proc and _proc.poll() is None:
            return False, f"控台已在运行 pid={_proc.pid}，请先停止"
        sock = SOCK_PATH
        if os.path.exists(sock):
            try:
                os.unlink(sock)
            except OSError:
                pass
        logf = open(os.path.join(DATA_DIR, "console.stdout.log"), "ab")
        _proc = subprocess.Popen(
            [CONSOLE_BIN, "--mode", mode, "--data-dir", DATA_DIR,
             "--worker", WORKER_BIN],
            stdout=logf, stderr=subprocess.STDOUT,
            cwd=ROOT)
        _mode = mode
        pid = _proc.pid
    # 等 socket 就绪
    deadline = time.time() + 5
    while time.time() < deadline:
        if os.path.exists(SOCK_PATH):
            break
        time.sleep(0.05)
    return True, {"pid": pid, "mode": mode}


def kill_console_force():
    """模拟网页强杀：SIGKILL，主进程不做任何退出清理。"""
    global _proc, _mode
    with _proc_lock:
        if not _proc or _proc.poll() is not None:
            _proc = None
            return False, "控台未在运行"
        pid = _proc.pid
        os.kill(pid, signal.SIGKILL)
        try:
            _proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
        _proc = None
        mode = _mode
        _mode = None
    return True, {"killed_pid": pid, "mode": mode}


def stop_console():
    """温和停止（页面重置用），顺带清理残留 worker。"""
    global _proc, _mode
    with _proc_lock:
        if _proc and _proc.poll() is None:
            try:
                os.kill(_proc.pid, signal.SIGTERM)
                _proc.wait(timeout=3)
            except (ProcessLookupError, subprocess.TimeoutExpired):
                try:
                    os.kill(_proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        _proc = None
        _mode = None
    # 兜底：清掉任何残留 worker，保证环境干净
    _kill_workers()
    return True, "stopped"


def _kill_workers():
    try:
        out = subprocess.run(["pgrep", "-x", "slot-worker"],
                             capture_output=True, text=True)
        for tok in out.stdout.split():
            try:
                os.kill(int(tok), signal.SIGKILL)
            except (ProcessLookupError, ValueError):
                pass
    except FileNotFoundError:
        pass


def console_call(payload):
    """向控台 UNIX socket 发一行 JSON 并取回 JSON 响应。"""
    if not os.path.exists(SOCK_PATH):
        raise RuntimeError("控台 socket 不存在，控台可能未启动或已被强杀")
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.settimeout(30)
    try:
        s.connect(SOCK_PATH)
        s.sendall((json.dumps(payload) + "\n").encode())
        chunks = []
        while True:
            buf = s.recv(65536)
            if not buf:
                break
            chunks.append(buf)
        raw = b"".join(chunks).decode().strip()
        if not raw:
            raise RuntimeError("控台返回空响应")
        return json.loads(raw)
    finally:
        s.close()


def _read_json(path):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def _pid_alive(pid):
    if not isinstance(pid, int) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def snapshot():
    """汇总页面所需的完整状态。"""
    pid = console_pid()
    console_state = _read_json(os.path.join(DATA_DIR, "console_state.json"))
    slots = []
    for name in sorted(os.listdir(DATA_DIR)) if os.path.isdir(DATA_DIR) else []:
        if not (name.startswith("slot") and name.endswith("_state.json")):
            continue
        st = _read_json(os.path.join(DATA_DIR, name))
        if st:
            st["proc_alive"] = _pid_alive(st.get("pid", -1))
            slots.append(st)
    reports = []
    rdir = os.path.join(DATA_DIR, "reports")
    if os.path.isdir(rdir):
        for name in sorted(os.listdir(rdir)):
            if name.endswith(".json"):
                rj = _read_json(os.path.join(rdir, name))
                if rj:
                    reports.append({"file": name, "data": rj})
    # 进程表视角的孤儿检查
    orphan_workers = []
    try:
        out = subprocess.run(["pgrep", "-x", "slot-worker"],
                             capture_output=True, text=True)
        for tok in out.stdout.split():
            wpid = int(tok)
            ppid = _ppid_of(wpid)
            orphan_workers.append({"pid": wpid, "ppid": ppid,
                                   "orphan": ppid in (1,)})
    except FileNotFoundError:
        pass
    return {
        "ts": time.time(),
        "console": {
            "running": pid is not None,
            "pid": pid,
            "mode": _mode,
            "state": console_state,
        },
        "slots": slots,
        "reports": reports,
        "proc_view": {"slot_workers": orphan_workers},
    }


def _ppid_of(pid):
    try:
        with open(f"/proc/{pid}/status", encoding="utf-8") as f:
            for line in f:
                if line.startswith("PPid:"):
                    return int(line.split()[1])
    except (OSError, ValueError):
        return None
    return None


class Handler(BaseHTTPRequestHandler):
    server_version = "AgingTroubleshoot/1.0"

    def log_message(self, *args):
        pass

    def _json(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _body_json(self):
        length = int(self.headers.get("Content-Length", 0))
        if not length:
            return {}
        try:
            return json.loads(self.rfile.read(length).decode())
        except ValueError:
            return {}

    def do_GET(self):
        if self.path in ("/", "/index.html"):
            return self._serve_file("index.html", "text/html; charset=utf-8")
        if self.path == "/api/snapshot":
            return self._json(200, snapshot())
        if self.path.startswith("/api/report/"):
            name = os.path.basename(self.path[len("/api/report/"):])
            rj = _read_json(os.path.join(DATA_DIR, "reports", name))
            if rj is None:
                return self._json(404, {"error": "not found"})
            return self._json(200, rj)
        if self.path == "/api/health":
            return self._json(200, {"ok": True})
        # 静态资源
        if self.path.startswith("/static/"):
            return self._serve_file(os.path.basename(self.path), None)
        return self._json(404, {"error": "not found"})

    def _serve_file(self, name, ctype):
        path = os.path.join(STATIC_DIR, name)
        if not os.path.isfile(path):
            return self._json(404, {"error": "static not found"})
        with open(path, "rb") as f:
            body = f.read()
        self.send_response(200)
        self.send_header("Content-Type",
                         ctype or "application/octet-stream")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        try:
            if self.path == "/api/console/start":
                mode = self._body_json().get("mode", "buggy")
                ok, info = start_console(mode)
                return self._json(200 if ok else 409, {"ok": ok, "info": info})
            if self.path == "/api/console/kill":
                ok, info = kill_console_force()
                return self._json(200 if ok else 409, {"ok": ok, "info": info})
            if self.path == "/api/console/stop":
                ok, info = stop_console()
                return self._json(200, {"ok": ok, "info": info})
            if self.path == "/api/dispatch":
                payload = self._body_json()
                req = {"cmd": "dispatch",
                       "slot": int(payload.get("slot", 1)),
                       "segments": payload.get("segments", [15, 10]),
                       "hold_first": int(payload.get("hold_first", 1))}
                return self._json(200, console_call(req))
            if self.path == "/api/release":
                payload = self._body_json()
                req = {"cmd": "release", "slot": int(payload.get("slot", 1))}
                return self._json(200, console_call(req))
            if self.path == "/api/reset-data":
                stop_console()
                shutil.rmtree(DATA_DIR, ignore_errors=True)
                _ensure_dirs()
                return self._json(200, {"ok": True})
            return self._json(404, {"error": "not found"})
        except RuntimeError as e:
            return self._json(409, {"ok": False, "error": str(e)})
        except Exception as e:  # noqa: BLE001
            return self._json(500, {"ok": False, "error": repr(e)})


def main():
    _ensure_dirs()
    port = int(os.environ.get("WEB_PORT", "8080"))
    httpd = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    print(f"排障网页已启动: http://0.0.0.0:{port}  data={DATA_DIR}", flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop_console()


if __name__ == "__main__":
    main()
