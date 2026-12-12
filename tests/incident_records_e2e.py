#!/usr/bin/env python3 -I
# -*- coding: utf-8 -*-
"""
排障任务书四条验收路径的端到端回归（真实 ELF + 真实 HTTP + 真实信号）：

  B. 1 号槽派两段 [15,10] 并停在 40℃；子进程被外部 SIGHUP(信号 1) 带走，
     控台收尸事件记下信号 1；槽位卡必须对账为：
       本次派单子进程号 + 最后实测温度 40℃ + 因 SIGHUP 退出（信号 1）
       + 未完检 + 无合格单；重拉控台后同一笔记录（同单号/PID）仍可见。
  C. 同槽接着跑下一笔：新代次卡片显示新 PID/存活；旧工单的退出结论被
     代次围栏隔离，只留在工单历史里，不覆盖新进程状态；序号连续。
  D. 控台先退出（SIGKILL）、子进程随后消失且控台 waitpid 与 worker 状态
     文件都没留下退出原因时，卡片显示“已退出，原因未知”；重拉后账本仍为未知。

运行：python3 -I tests/incident_records_e2e.py
（仅用标准库；会在 /tmp/aging-incident-* 下创建独立数据目录并使用临时端口。）
"""
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BASE = "/tmp/aging-incident"
results = []


def check(name, cond, detail=""):
    results.append((name, bool(cond)))
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}")


def wait_until(pred, timeout=10.0, interval=0.1):
    end = time.time() + timeout
    while time.time() < end:
        try:
            if pred():
                return True
        except Exception:
            pass
        time.sleep(interval)
    return False


def free_port():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class WebServer:
    def __init__(self, tag, data):
        self.tag = tag
        self.port = free_port()
        self.data = data
        shutil.rmtree(data, ignore_errors=True)
        os.makedirs(data, exist_ok=True)
        env = dict(os.environ, AGING_DATA_DIR=data, WEB_PORT=str(self.port))
        log = open(os.path.join(BASE, f"web-{tag}.log"), "wb")
        self.proc = subprocess.Popen(
            [sys.executable, "-I", os.path.join(ROOT, "web", "app.py")],
            stdout=log, stderr=subprocess.STDOUT, cwd=ROOT, env=env)

    def _url(self, path):
        return f"http://127.0.0.1:{self.port}{path}"

    def get(self, path):
        return json.load(urllib.request.urlopen(self._url(path), timeout=10))

    def post(self, path, obj=None, timeout=35):
        req = urllib.request.Request(
            self._url(path), data=json.dumps(obj or {}).encode(),
            headers={"Content-Type": "application/json"}, method="POST")
        return json.load(urllib.request.urlopen(req, timeout=timeout))

    def html(self, path="/"):
        return urllib.request.urlopen(self._url(path), timeout=10).read().decode("utf-8")

    def health(self):
        return wait_until(lambda: _health(self), 8)

    def card(self, slot=1):
        snap = self.get("/api/snapshot")
        card = next((x for x in snap["slots"] if x["slot"] == slot), None)
        return card, snap

    def stop(self):
        try:
            self.post("/api/console/stop")
        except Exception:
            pass
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()


def _health(web):
    try:
        web.get("/api/health")
        return True
    except Exception:
        return False


def pid_dead(pid):
    try:
        os.kill(pid, 0)
        return False
    except ProcessLookupError:
        return True
    except PermissionError:
        return False


def report_files(data):
    rdir = os.path.join(data, "reports")
    return sorted(os.listdir(rdir)) if os.path.isdir(rdir) else []


def scenario_bc():
    print("\n===== B/C：SIGHUP@40 对账 + 重拉持久化 + 同槽代次围栏 =====")
    data = os.path.join(BASE, "bc-data")
    web = WebServer("bc", data)
    pid1 = seq1 = None
    try:
        check("BC 网页健康", web.health())
        page = web.html("/")
        check("BC 页面包含新卡片文案（最后实测温度/原因未知/派单号）",
              all(k in page for k in ("最后实测温度", "原因未知", "本次派单号", "派单工单记录")),
              "index.html 关键文案缺失" if not all(
                  k in page for k in ("最后实测温度", "原因未知", "本次派单号", "派单工单记录")) else "")

        r = web.post("/api/console/start", {"mode": "steady"})
        check("B 启动 steady 控台", r.get("ok") is True, str(r))
        d = web.post("/api/dispatch", {"slot": 1, "segments": [15, 10], "hold_first": 1})
        check("B 派单 [15,10] 受理并回传 order_seq/worker_pid",
              d.get("ok") is True and isinstance(d.get("order_seq"), int)
              and d.get("worker_pid", 0) > 0, json.dumps(d, ensure_ascii=False))
        seq1, pid1 = d["order_seq"], d["worker_pid"]

        ok = wait_until(lambda: (lambda c: c and c["status"] == "running"
                                 and c["phase"] == "HOLD" and c["temp"] == 40)(web.card()[0]), 8)
        c, _ = web.card()
        check("B 首段稳态停在 40℃（25+15）且存活", ok, json.dumps(c, ensure_ascii=False)[:400])
        check("B 卡片 PID 就是本次派单子进程号", c["pid"] == pid1)

        os.kill(pid1, signal.SIGHUP)
        ok = wait_until(lambda: (lambda c: c and c["status"] == "exited_signal"
                                 and c.get("term_sig") == 1)(web.card()[0]), 10)
        c, snap = web.card()
        check("B 卡片对账为 SIGHUP(信号1) 退出", ok and c.get("term_sig_name") == "SIGHUP",
              json.dumps(c, ensure_ascii=False)[:500])
        check("B 原因文案为“因 SIGHUP 退出（信号 1）”",
              c.get("exit_reason") == "因 SIGHUP 退出（信号 1）", c.get("exit_reason"))
        check("B 显示本次子进程号与最后实测 40℃",
              c["pid"] == pid1 and c["last_temp"] == 40 and c["temp"] == 40)
        check("B 未完检、无合格单",
              c["inspection"] == "incomplete" and c["inspection_label"] == "未完检"
              and c["qualified"] is False and c["report_name"] is None
              and report_files(data) == [])
        check("B 进程表视角子进程已不存在", c["proc_alive"] is False)

        o1 = next((o for o in snap["orders"] if o["order_seq"] == seq1), None)
        check("B 工单账本持久化 SIGHUP@40",
              o1 and o1["status"] == "exited_signal" and o1["term_sig"] == 1
              and o1["last_temp"] == 40 and o1["worker_pid"] == pid1,
              json.dumps(o1, ensure_ascii=False)[:400])
        texts = [e["text"] for e in snap["console"]["state"]["events"]]
        check("B 控台事件流记录信号 1 与该 pid",
              any("信号 1" in t and str(pid1) in t for t in texts), json.dumps(texts[-3:], ensure_ascii=False))

        # 重拉控台（同一数据目录）
        check("B 强杀旧控台", web.post("/api/console/kill").get("ok") is True)
        wait_until(lambda: web.get("/api/snapshot")["console"]["running"] is False, 5)
        check("B 重拉控台", web.post("/api/console/start", {"mode": "steady"}).get("ok") is True)
        ok = wait_until(lambda: (lambda c: c and c["order_seq"] == seq1
                                 and c["status"] == "exited_signal"
                                 and c.get("term_sig") == 1)(web.card()[0]), 8)
        c2, snap2 = web.card()
        check("B 重拉后同一笔记录仍在（同单号/同 PID/40℃/SIGHUP/未完检/无单）",
              ok and c2["pid"] == pid1 and c2["last_temp"] == 40
              and c2["term_sig_name"] == "SIGHUP" and c2["inspection"] == "incomplete"
              and not c2["report_name"] and report_files(data) == [],
              json.dumps(c2, ensure_ascii=False)[:500])
        check("B 重拉后事件流仍可见信号 1 记录",
              any("信号 1" in e["text"] for e in snap2["console"]["state"]["events"]))

        # C：同槽下一笔
        d2 = web.post("/api/dispatch", {"slot": 1, "segments": [15, 10], "hold_first": 1})
        check("C 同槽第二笔受理且序号连续递增（重拉后下一号）",
              d2.get("ok") and d2["order_seq"] == seq1 + 1 and d2["worker_pid"] > 0,
              json.dumps(d2, ensure_ascii=False))
        seq2, pid2 = d2["order_seq"], d2["worker_pid"]
        ok = wait_until(lambda: (lambda c: c and c["order_seq"] == seq2 and c["pid"] == pid2
                                 and c["status"] == "running" and c["temp"] == 40
                                 and c["phase"] == "HOLD")(web.card()[0]), 8)
        c3, snap3 = web.card()
        check("C 当前卡片切到新进程（新 PID/存活/40℃ HOLD）", ok,
              json.dumps(c3, ensure_ascii=False)[:400])
        check("C 新卡片不带旧单 SIGHUP 结论",
              c3["status"] == "running" and c3["alive"] is True and c3.get("term_sig") is None)
        old = next((o for o in snap3["orders"] if o["order_seq"] == seq1), None)
        new = next((o for o in snap3["orders"] if o["order_seq"] == seq2), None)
        check("C 旧工单结论隔离保留、新工单在途，互不覆盖",
              old and old["status"] == "exited_signal" and old["term_sig"] == 1
              and new and new["status"] == "running" and new["worker_pid"] == pid2
              and len(snap3["orders"]) >= 2)
    finally:
        web.stop()
        subprocess.run(["pkill", "-9", "-x", "slot-worker"], check=False)


def scenario_d():
    print("\n===== D：控台先退出、子进程后消失且无原因 -> 原因未知 =====")
    data = os.path.join(BASE, "d-data")
    web = WebServer("d", data)
    pid = seq = None
    try:
        check("D 网页健康", web.health())
        check("D 启动 steady 控台", web.post("/api/console/start", {"mode": "steady"}).get("ok") is True)
        d = web.post("/api/dispatch", {"slot": 1, "segments": [15, 10], "hold_first": 1})
        seq, pid = d["order_seq"], d["worker_pid"]
        wait_until(lambda: (lambda c: c and c["phase"] == "HOLD" and c["temp"] == 40)(web.card()[0]), 8)
        c, snap = web.card()
        check("D  staging：40℃ HOLD 存活", c["status"] == "running" and c["pid"] == pid
              and snap["console"]["pid"], json.dumps(c, ensure_ascii=False)[:300])

        # 冻结 worker：使控台死亡带来的 pdeath SIGTERM 挂起、worker 无机会写 ESTOP。
        os.kill(pid, signal.SIGSTOP)
        time.sleep(0.3)
        # 控台先退出（SIGKILL：无收尸、无清理）
        check("D 控台先被 SIGKILL", web.post("/api/console/kill").get("ok") is True)
        wait_until(lambda: web.get("/api/snapshot")["console"]["running"] is False, 5)
        # 子进程随后消失（SIGKILL）：两边都不会留下退出原因
        os.kill(pid, signal.SIGKILL)
        wait_until(lambda: pid_dead(pid), 5)
        time.sleep(0.3)

        ok = wait_until(lambda: (lambda c: c and c["status"] == "exited_unknown")(web.card()[0]), 10)
        c2, snap = web.card()
        check("D 卡片显示已退出、原因未知", ok, json.dumps(c2, ensure_ascii=False)[:500])
        check("D 未知文案准确且不编造信号，保留 PID/停温 40",
              c2.get("exit_reason") == "已退出，原因未知" and c2.get("term_sig") is None
              and c2["pid"] == pid and c2["last_temp"] == 40
              and snap["console"]["running"] is False)

        # 重拉控台：新控台对账历史账本并把该单持久化为 unknown
        check("D 重拉控台", web.post("/api/console/start", {"mode": "steady"}).get("ok") is True)
        ok = wait_until(lambda: (lambda c: c and c["status"] == "exited_unknown"
                                 and c["order_seq"] == seq)(web.card()[0]), 10)
        c3, _ = web.card()
        check("D 重拉后仍为已退出/原因未知、停在 40℃",
              ok and c3["last_temp"] == 40 and c3.get("exit_reason") == "已退出，原因未知",
              json.dumps(c3, ensure_ascii=False)[:400])

        ofile = os.path.join(data, "orders", f"order-{seq:06d}.json")
        def ledger_unknown():
            try:
                return json.load(open(ofile, encoding="utf-8")).get("status") == "exited_unknown"
            except OSError:
                return False
        check("D 工单账本最终持久化 exited_unknown", wait_until(ledger_unknown, 8))
    finally:
        try:
            os.kill(pid, signal.SIGCONT)
        except Exception:
            pass
        web.stop()
        subprocess.run(["pkill", "-9", "-x", "slot-worker"], check=False)


def scenario_e_completion():
    print("\n===== E：正常放行跑完全段 -> 完检合格单 -> 重拉可查 -> 同槽再派 =====")
    data = os.path.join(BASE, "e-data")
    web = WebServer("e", data)
    seq1 = pid1 = None
    try:
        check("E 网页健康", web.health())
        check("E 启动 steady 控台", web.post("/api/console/start", {"mode": "steady"}).get("ok") is True)
        d = web.post("/api/dispatch", {"slot": 1, "segments": [15, 10], "hold_first": 1})
        seq1, pid1 = d["order_seq"], d["worker_pid"]
        wait_until(lambda: (lambda c: c and c["phase"] == "HOLD" and c["temp"] == 40)(web.card()[0]), 8)
        check("E 首段停 40", web.card()[0]["temp"] == 40)
        r = web.post("/api/release", {"slot": 1})
        check("E 放行次段", r.get("ok") is True, str(r))
        ok = wait_until(lambda: (lambda c: c and c["status"] == "completed"
                                 and c["qualified"] is True)(web.card()[0]), 12)
        c, snap = web.card()
        check("E 卡片对账为已完检/合格/终温 50",
              ok and c["temp"] == 50 and c["inspection"] == "complete"
              and c["report_name"] and c["report_name"].startswith("slot1-"),
              json.dumps(c, ensure_ascii=False)[:400])
        check("E 合格单区有一份报告", len(snap["reports"]) == 1
              and snap["reports"][0]["data"]["final_temp"] == 50,
              json.dumps([x["file"] for x in snap["reports"]]))

        check("E 重拉控台", web.post("/api/console/kill").get("ok") is True)
        wait_until(lambda: web.get("/api/snapshot")["console"]["running"] is False, 5)
        check("E 重拉控台启动", web.post("/api/console/start", {"mode": "steady"}).get("ok") is True)
        ok = wait_until(lambda: (lambda c: c and c["order_seq"] == seq1
                                 and c["status"] == "completed" and c["qualified"])(web.card()[0]), 10)
        c2, snap2 = web.card()
        check("E 重拉后合格记录仍在（同单号/终温50/报告名）",
              ok and c2["temp"] == 50 and c2["report_name"] == c["report_name"]
              and len(snap2["reports"]) == 1, json.dumps(c2, ensure_ascii=False)[:400])

        d2 = web.post("/api/dispatch", {"slot": 1, "segments": [15, 10], "hold_first": 1})
        check("E 完检后同槽可再派新单", d2.get("ok") and d2["order_seq"] == seq1 + 1,
              json.dumps(d2, ensure_ascii=False))
        ok = wait_until(lambda: (lambda c: c and c["order_seq"] == d2["order_seq"]
                                 and c["status"] == "running" and c["temp"] == 40)(web.card()[0]), 8)
        c3, _ = web.card()
        check("E 新单卡片为在途新进程，旧合格单不覆盖",
              ok and c3["pid"] == d2["worker_pid"] and c3.get("report_name") is None,
              json.dumps(c3, ensure_ascii=False)[:300])
    finally:
        web.stop()
        subprocess.run(["pkill", "-9", "-x", "slot-worker"], check=False)


def main():
    os.makedirs(BASE, exist_ok=True)
    scenario_bc()
    scenario_d()
    scenario_e_completion()
    print("\n================ 事故记录回归汇总 ================")
    nfail = sum(1 for _, ok in results if not ok)
    for name, ok in results:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}")
    print(f"\n共 {len(results)} 项，失败 {nfail} 项")
    sys.exit(1 if nfail else 0)


if __name__ == "__main__":
    main()
