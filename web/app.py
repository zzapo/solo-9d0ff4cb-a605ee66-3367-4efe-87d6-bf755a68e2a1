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
        if _proc and _proc.poll() is None:
            return _proc.pid
    # 兜底：控台不是本 Web 进程拉起的（外部启动 / Web 重启过）时，
    # 用 console_state.json 里的 pid + /proc 存活判断。
    cs = _read_json(os.path.join(DATA_DIR, "console_state.json"))
    if cs and isinstance(cs.get("pid"), int) and _pid_alive(cs["pid"]):
        return cs["pid"]
    return None


def console_mode():
    with _proc_lock:
        if _mode:
            return _mode
    cs = _read_json(os.path.join(DATA_DIR, "console_state.json"))
    return (cs or {}).get("mode") if cs else None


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


def _signal_name(sig):
    try:
        return signal.Signals(int(sig)).name
    except (ValueError, AttributeError, TypeError):
        return f"SIG{sig}"


def _read_order_records():
    """读取控台持久化的派单工单账本 orders/order-*.json（按序号升序）。"""
    odir = os.path.join(DATA_DIR, "orders")
    records = []
    if os.path.isdir(odir):
        for name in sorted(os.listdir(odir)):
            if name.startswith("order-") and name.endswith(".json"):
                rj = _read_json(os.path.join(odir, name))
                if rj:
                    records.append(rj)
    records.sort(key=lambda r: r.get("order_seq") or 0)
    return records


def _read_worker_state_files():
    """槽位 -> worker 自身状态文件（每槽一个，始终是该槽最新子进程写的）。"""
    out = {}
    if not os.path.isdir(DATA_DIR):
        return out
    for name in os.listdir(DATA_DIR):
        if name.startswith("slot") and name.endswith("_state.json"):
            try:
                slot = int(name[len("slot"):-len("_state.json")])
            except ValueError:
                continue
            st = _read_json(os.path.join(DATA_DIR, name))
            if st:
                out[slot] = st
    return out


def _reconcile_card(slot, order, w, cs, console_running=False):
    """
    把“工单账本（控台收尸/落盘）+ worker 状态文件（最后实测温度）+
    console_state 槽位记录（waitpid 信号）+ /proc 存活”四方证据对账成
    一张槽位卡。所有退出结论都绑定 order_seq / worker_pid 代次：
    旧工单的回报永远不会写到该槽当前卡片上。
    """
    order = order or {}
    w = w or {}
    cs = cs or {}

    pid = -1
    if isinstance(order.get("worker_pid"), int) and order["worker_pid"] > 0:
        pid = order["worker_pid"]
    elif isinstance(w.get("pid"), int) and w["pid"] > 0:
        pid = w["pid"]
    elif isinstance(cs.get("worker_pid"), int) and cs["worker_pid"] > 0:
        pid = cs["worker_pid"]

    proc_alive = _pid_alive(pid) if pid > 0 else False
    w_same = isinstance(w.get("pid"), int) and w["pid"] == pid and pid > 0
    o_status = order.get("status")
    card = {"slot": slot, "order_seq": order.get("order_seq"),
            "order_id": order.get("order_id"), "pid": pid if pid > 0 else None,
            "worker_pid": pid if pid > 0 else None}

    # ---- 温度 / 相位 / 曲线：优先同代 worker 文件（最后实测），否则用工单冻结值 ----
    if w_same:
        card["temp"] = w.get("temp") if isinstance(w.get("temp"), int) else order.get("last_temp", 25)
        card["phase"] = w.get("phase") or order.get("phase")
        card["segments"] = w.get("segments") or order.get("segments") or []
        card["targets"] = w.get("targets") or order.get("targets") or []
        card["ppid"] = w.get("ppid")
    else:
        card["temp"] = order.get("last_temp") if isinstance(order.get("last_temp"), int) else w.get("temp")
        card["phase"] = order.get("phase") or w.get("phase")
        card["segments"] = order.get("segments") or w.get("segments") or []
        card["targets"] = order.get("targets") or w.get("targets") or []
        card["ppid"] = w.get("ppid")
    card["last_temp"] = card["temp"]

    report_path = None
    if w_same and w.get("report"):
        report_path = w["report"]
    elif order.get("report_path"):
        report_path = order["report_path"]
    card["report"] = report_path
    card["report_name"] = os.path.basename(report_path) if report_path else order.get("report_name")
    # 透传 worker 状态文件里的其余字段，保持与旧版快照卡片的字段兼容
    for k in ("init_temp", "comm", "updated_at_ms"):
        if w.get(k) is not None:
            card[k] = w[k]

    # ---- 收集“退出原因”证据（按权威度：worker 自报 ESTOP > 控台 waitpid > 工单） ----
    sig = None
    if w_same and w.get("alive") is False and isinstance(w.get("term_sig"), int) and w["term_sig"] > 0:
        sig = w["term_sig"]
    if sig is None and cs.get("worker_pid") == pid and cs.get("alive") is False:
        cs_sig = cs.get("term_sig")
        if isinstance(cs_sig, int) and cs_sig > 0:
            sig = cs_sig
    if sig is None and o_status == "exited_signal":
        o_sig = order.get("term_sig")
        if isinstance(o_sig, int) and o_sig > 0:
            sig = o_sig

    completed = (o_status == "completed"
                 or (w_same and w.get("phase") == "DONE" and bool(w.get("report")))
                 or (order.get("inspection") == "complete" and bool(card["report_name"])))

    term_name = _signal_name(sig) if sig else (order.get("term_sig_name") or None)
    code = None
    if w_same and isinstance(w.get("exit_code"), int) and w["exit_code"] > 0:
        code = w["exit_code"]
    elif cs.get("worker_pid") == pid and isinstance(cs.get("exit_code"), int) and cs["exit_code"] >= 0:
        code = cs["exit_code"]
    elif isinstance(order.get("exit_code"), int) and order["exit_code"] >= 0:
        code = order["exit_code"]

    if completed:
        status, alive, inspection = "completed", False, "complete"
        reason = "全部段位跑完，已出具合格单"
        sig = sig if sig else None
    elif sig:
        status, alive, inspection = "exited_signal", False, "incomplete"
        reason = f"因 {term_name} 退出（信号 {sig}）"
    elif code is not None and code > 0:
        if code > 128:
            sig2 = code - 128
            term_name = _signal_name(sig2)
            status, alive, inspection = "exited_signal", False, "incomplete"
            sig = sig2
            reason = f"因 {term_name} 退出（信号 {sig2}）"
        else:
            status, alive, inspection = "exited_code", False, "incomplete"
            reason = f"子进程退出（exit={code}）"
    elif o_status == "exited_unknown" and not proc_alive:
        status, alive, inspection = "exited_unknown", False, "incomplete"
        reason = order.get("exit_reason") or "已退出，原因未知"
    elif not proc_alive:
        # 控台先退出、子进程随后消失，waitpid 与 worker 状态文件都没留下原因
        status, alive, inspection = "exited_unknown", False, "incomplete"
        reason = "已退出，原因未知"
    else:
        status, alive, inspection = "running", True, "incomplete"
        reason = "进程存活"

    labels = {
        "running": "进程存活",
        "exited_signal": f"已退出 · {term_name or ('信号' + str(sig))}",
        "exited_code": "已退出",
        "completed": "已完检",
        "exited_unknown": "已退出 · 原因未知",
    }
    card.update({
        "alive": alive,
        "proc_alive": proc_alive,
        "status": status,
        "status_label": labels[status],
        "exit_reason": reason,
        "reason_kind": ("signal" if status == "exited_signal" else
                        "code" if status == "exited_code" else
                        "complete" if status == "completed" else
                        "unknown" if status == "exited_unknown" else "running"),
        "term_sig": sig,
        "term_sig_name": term_name,
        "exit_code": code,
        "inspection": inspection,
        "inspection_label": "已完检" if inspection == "complete" else "未完检",
        "qualified": status == "completed" and bool(card["report_name"]),
        "created_at_ms": order.get("created_at_ms"),
        "spawned_at_ms": order.get("spawned_at_ms"),
        "ended_at_ms": order.get("ended_at_ms"),
        "console_alive": console_running,
    })
    return card


def snapshot():
    """汇总页面所需的完整状态（槽位卡为四方证据对账后的当前代次视图）。"""
    pid = console_pid()
    console_state = _read_json(os.path.join(DATA_DIR, "console_state.json"))
    console_running = pid is not None

    orders = _read_order_records()
    worker_states = _read_worker_state_files()
    console_slots = {}
    for rec in (console_state or {}).get("slots", []) or []:
        if isinstance(rec, dict) and isinstance(rec.get("slot"), int):
            console_slots[rec["slot"]] = rec

    slots_by_slot = {}
    for o in orders:
        slots_by_slot.setdefault(o.get("slot"), []).append(o)
    slot_keys = set(slots_by_slot) | set(worker_states) | set(console_slots)
    slots = []
    for slot in sorted(k for k in slot_keys if isinstance(k, int)):
        olist = sorted(slots_by_slot.get(slot, []),
                       key=lambda r: r.get("order_seq") or 0)
        current_order = olist[-1] if olist else None
        slots.append(_reconcile_card(
            slot, current_order, worker_states.get(slot),
            console_slots.get(slot), console_running))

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
            "running": console_running,
            "pid": pid,
            "mode": console_mode(),
            "state": console_state,
        },
        "slots": slots,
        "orders": orders,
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
