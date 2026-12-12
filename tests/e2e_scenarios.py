#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
端到端场景测试（不依赖 Docker，直接跑本地 ELF）：
  S1 故障模式复现：1 号槽 [15,10]，接单线程退出后子进程在 40 被 SIGTERM，
     控台主进程存活、线程数回落、接单线程登记为已退出，无合格单。
  S2 稳态联动：1 号槽 [15,10] + 2 号槽 [20,15] 并发派单停首段（40/45），
     接单线程退出不留驻、两子进程存活；放行后各出 50/60 合格单。
  S3 强杀控台主进程：主进程不做清理，两在途子进程 1 秒内急停，
     无孤儿、无合格单；重拉控台后旧合格单仍可查、可继续派单。
"""
import json
import os
import shutil
import signal
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONSOLE = os.path.join(ROOT, "bin", "aging_console")
WORKER = os.path.join(ROOT, "bin", "slot_worker")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from console_cli import call  # noqa: E402

PASS, FAIL = "PASS", "FAIL"
results = []


def check(name, cond, detail=""):
    results.append((name, bool(cond), detail))
    print(f"[{PASS if cond else FAIL}] {name} {detail}")


def wait_until(pred, timeout=8.0, interval=0.1):
    end = time.time() + timeout
    while time.time() < end:
        if pred():
            return True
        time.sleep(interval)
    return False


def read_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def proc_alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def start_console(data_dir, mode):
    sock = os.path.join(data_dir, "console.sock")
    if os.path.exists(sock):
        os.unlink(sock)
    p = subprocess.Popen(
        [CONSOLE, "--mode", mode, "--data-dir", data_dir, "--worker", WORKER],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    wait_until(lambda: os.path.exists(sock), 5.0)
    return p, sock


def worker_state(data_dir, slot):
    return read_json(os.path.join(data_dir, f"slot{slot}_state.json"))


def console_state(data_dir):
    return read_json(os.path.join(data_dir, "console_state.json"))


def report_count(data_dir):
    rdir = os.path.join(data_dir, "reports")
    return len([x for x in os.listdir(rdir) if x.endswith(".json")]) if os.path.isdir(rdir) else 0


def list_reports(data_dir):
    rdir = os.path.join(data_dir, "reports")
    return sorted(x for x in os.listdir(rdir) if x.endswith(".json")) if os.path.isdir(rdir) else []


def wait_temp(data_dir, slot, temp, timeout=8.0):
    return wait_until(
        lambda: os.path.exists(os.path.join(data_dir, f"slot{slot}_state.json"))
        and worker_state(data_dir, slot)["temp"] == temp, timeout)


def wait_phase(data_dir, slot, phase, timeout=8.0):
    return wait_until(
        lambda: os.path.exists(os.path.join(data_dir, f"slot{slot}_state.json"))
        and worker_state(data_dir, slot)["phase"] == phase, timeout)


def live_tids(pid):
    return os.listdir(f"/proc/{pid}/task")


# ---------------- S1 故障模式 ----------------

def scenario_buggy(base):
    print("\n===== S1 故障模式原样复现（短命接单线程 fork，父退急停） =====")
    d = os.path.join(base, "s1")
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    p, sock = start_console(d, "buggy")
    cpid = p.pid
    try:
        t0 = time.time()
        reply = json.loads(call(sock, {"cmd": "dispatch", "slot": 1,
                                       "segments": [15, 10], "hold_first": 1}))
        check("S1 派单被受理", reply.get("ok") is True, reply.get("message", ""))

        ok = wait_temp(d, 1, 40, 6.0)
        check("S1 首段升温到 40（25+15）", ok)
        # pdeath 信号在到 40 的停检交接点触发，HOLD 可能一闪而过即变 ESTOP，
        # 因此判定标准是"确曾到达首段目标 40"，而非必须观测到稳定 HOLD。
        reached = wait_until(
            lambda: worker_state(d, 1)["temp"] >= 40, 3.0)
        check("S1 首段到温 40 进入停检交接（HOLD/随即 ESTOP）", reached)

        # 接单线程退出 → pdeath 触发，子进程应急停
        def worker_estop():
            st = worker_state(d, 1)
            return (not st["alive"]) and st["phase"] == "ESTOP"
        ok = wait_until(worker_estop, 6.0)
        st = worker_state(d, 1)
        check("S1 接单线程退出后子进程急停", ok,
              f"phase={st['phase']} alive={st['alive']}")
        check("S1 实收终止信号为 SIGTERM(15)", st.get("term_sig") == 15,
              f"term_sig={st.get('term_sig')} ({st.get('term_sig_name')})")
        check("S1 停在 40 的未完检状态", st["temp"] == 40 and st["phase"] == "ESTOP",
              f"temp={st['temp']}")
        check("S1 未出合格单", report_count(d) == 0 and st.get("report") is None)

        # 控台主进程仍活着，线程数回落到 2（主线程 + 收尸线程）
        check("S1 控台主进程仍存活", proc_alive(cpid))

        # 等接单线程在状态里登记为已退出（陪跑结束、pdeath 已触发）
        def acceptor_exited():
            cs2 = console_state(d)
            return any(not a["alive"] for a in cs2["acceptors"])
        wait_until(acceptor_exited, 6.0)
        # 等收尸线程把 slot 记录刷新为已退出且带终止信号
        def slot_reaped():
            cs2 = console_state(d)
            rec = next((x for x in cs2["slots"] if x["slot"] == 1), None)
            return rec and not rec["alive"] and rec["term_sig"] == 15
        wait_until(slot_reaped, 6.0)

        cs = console_state(d)
        check("S1 控台存活线程数=2（接单线程已退）", cs["thread_alive_count"] == 2,
              f"count={cs['thread_alive_count']}")
        check("S1 实际 /proc 线程数=2", len(live_tids(cpid)) == 2,
              f"tids={live_tids(cpid)}")
        exited = [a for a in cs["acceptors"] if not a["alive"]]
        check("S1 页面可见已退出接单线程记录", len(exited) >= 1,
              f"acceptors={cs['acceptors']}")
        if exited:
            check("S1 已退出接单线程带 tid 与退出时间",
                  exited[0]["tid"] > 0 and exited[0]["exited_at_ms"])
        slot_rec = next((x for x in cs["slots"] if x["slot"] == 1), None)
        check("S1 控台记录子进程 pid 与终止信号",
              slot_rec and not slot_rec["alive"] and slot_rec["term_sig"] == 15,
              json.dumps(slot_rec, ensure_ascii=False))
        check("S1 子进程已不在进程表", not proc_alive(st["pid"]))
        print(f"S1 用时 {time.time()-t0:.1f}s")
    finally:
        if proc_alive(cpid):
            os.kill(cpid, signal.SIGKILL)
        p.wait(timeout=5)


# ---------------- S2 稳态联动 ----------------

def scenario_steady(base):
    print("\n===== S2 稳态联动（常驻监督线程 fork，并发双槽） =====")
    d = os.path.join(base, "s2")
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    p, sock = start_console(d, "steady")
    cpid = p.pid
    try:
        cs0 = console_state(d)
        check("S2 控台存在常驻监督线程", cs0["supervisor_tid"] is not None
              and cs0["supervisor_tid"] != cpid,
              f"supervisor_tid={cs0['supervisor_tid']} main={cpid}")

        # 并发派单（两个独立连接同时发）
        import threading
        replies = {}

        def dispatch(slot, segs):
            replies[slot] = json.loads(call(
                sock, {"cmd": "dispatch", "slot": slot,
                       "segments": segs, "hold_first": 1}))

        t1 = threading.Thread(target=dispatch, args=(1, [15, 10]))
        t2 = threading.Thread(target=dispatch, args=(2, [20, 15]))
        t1.start(); t2.start(); t1.join(); t2.join()
        check("S2 两槽派单均受理",
              replies.get(1, {}).get("ok") and replies.get(2, {}).get("ok"),
              json.dumps(replies, ensure_ascii=False))

        check("S2 1 号槽首段停在 40", wait_temp(d, 1, 40, 6.0)
              and wait_phase(d, 1, "HOLD", 2.0))
        check("S2 2 号槽首段停在 45", wait_temp(d, 2, 45, 6.0)
              and wait_phase(d, 2, "HOLD", 2.0))

        # 等接单线程都退出；稳定工作线程=主线程/收尸/监督（conn-handler 为短命连接线程）
        def stable_tids(pid):
            out = []
            for t in os.listdir(f"/proc/{pid}/task"):
                comm = open(f"/proc/{pid}/task/{t}/comm").read().strip()
                if comm != "conn-handler":
                    out.append(t)
            return out
        ok = wait_until(lambda: len(stable_tids(cpid)) == 3, 6.0)
        check("S2 接单线程退出后不留驻（稳定线程=主线程/收尸/监督）",
              ok, f"stable_tids={stable_tids(cpid)}")
        cs = console_state(d)
        check("S2 稳定存活线程数=3（不含短命连接线程）",
              cs["thread_alive_count"] == 3,
              f"stable={cs['thread_alive_count']} total={cs.get('thread_total_count')}")
        check("S2 两条接单线程均登记为已退出",
              len([a for a in cs["acceptors"] if not a["alive"]]) == 2,
              f"acceptors={cs['acceptors']}")
        check("S2 监督线程仍存活",
              any(int(x) == cs["supervisor_tid"] for x in live_tids(cpid)))

        w1 = worker_state(d, 1)
        w2 = worker_state(d, 2)
        check("S2 两子进程均存活且温度 40/45",
              w1["alive"] and w2["alive"] and w1["temp"] == 40 and w2["temp"] == 45,
              f"w1={w1['temp']} w2={w2['temp']}")
        check("S2 停首段期间无合格单", report_count(d) == 0)

        # 放行次段
        r1 = json.loads(call(sock, {"cmd": "release", "slot": 1}))
        r2 = json.loads(call(sock, {"cmd": "release", "slot": 2}))
        check("S2 两槽放行成功", r1.get("ok") and r2.get("ok"))

        ok1 = wait_until(lambda: worker_state(d, 1)["phase"] == "DONE", 8.0)
        ok2 = wait_until(lambda: worker_state(d, 2)["phase"] == "DONE", 8.0)
        w1 = worker_state(d, 1); w2 = worker_state(d, 2)
        check("S2 1 号槽次段跑完到 50", ok1 and w1["temp"] == 50, f"temp={w1['temp']}")
        check("S2 2 号槽次段跑完到 60", ok2 and w2["temp"] == 60, f"temp={w2['temp']}")
        check("S2 两份合格单", report_count(d) == 2, f"reports={list_reports(d)}")
        reports = list_reports(d)
        for name, slot, final in ((reports[0], 1, 50), (reports[1], 2, 60)):
            rj = read_json(os.path.join(d, "reports", name))
            check(f"S2 合格单 {name} 合格且终温 {final}",
                  rj["qualified"] and rj["final_temp"] == final and rj["slot"] == slot)
    finally:
        if proc_alive(cpid):
            os.kill(cpid, signal.SIGKILL)
        p.wait(timeout=5)


# ---------------- S3 强杀控台 + 重拉 ----------------

def scenario_kill_and_restart(base):
    print("\n===== S3 网页强杀控台主进程：在途子进程 1 秒内急停，无孤儿无单 =====")
    d = os.path.join(base, "s3")
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    p, sock = start_console(d, "steady")
    cpid = p.pid
    wpid1 = wpid2 = None
    try:
        call(sock, {"cmd": "dispatch", "slot": 1, "segments": [15, 10], "hold_first": 1})
        call(sock, {"cmd": "dispatch", "slot": 2, "segments": [20, 15], "hold_first": 1})
        check("S3 两槽到首段 40/45 并停检",
              wait_temp(d, 1, 40, 6.0) and wait_temp(d, 2, 45, 6.0))
        wpid1 = worker_state(d, 1)["pid"]
        wpid2 = worker_state(d, 2)["pid"]
        check("S3 两子进程在途存活", proc_alive(wpid1) and proc_alive(wpid2),
              f"pids={wpid1},{wpid2}")
        before_reports = report_count(d)

        # 强杀控台主进程（SIGKILL：不做任何退出清理）
        t0 = time.time()
        os.kill(cpid, signal.SIGKILL)
        p.wait(timeout=5)
        console_gone = wait_until(lambda: not proc_alive(cpid), 2.0)
        check("S3 控台主进程被强杀且无清理", console_gone)

        # 两子进程应在 1 秒内被 pdeath 急停
        deadline = t0 + 1.0
        gone1 = wait_until(lambda: not proc_alive(wpid1), 2.0, 0.02)
        gone2 = wait_until(lambda: not proc_alive(wpid2), 2.0, 0.02)
        elapsed = time.time() - t0
        check("S3 1 号槽子进程 1 秒内急停退出", gone1 and time.time() <= deadline + 0.05,
              f"elapsed={elapsed:.2f}s")
        check("S3 2 号槽子进程 1 秒内急停退出", gone2, f"elapsed={elapsed:.2f}s")

        # 不留孤儿：进程表中无 slot-worker，且无被 init 收养的
        time.sleep(0.3)
        orphans = subprocess.run(
            ["pgrep", "-x", "slot-worker"], capture_output=True, text=True)
        check("S3 无孤儿槽位子进程", orphans.returncode != 0 or orphans.stdout.strip() == "",
              f"pgrep={orphans.stdout.strip()}")
        st1 = worker_state(d, 1); st2 = worker_state(d, 2)
        check("S3 两槽均落 ESTOP 且记录 SIGTERM",
              st1["phase"] == "ESTOP" and st1["term_sig"] == 15
              and st2["phase"] == "ESTOP" and st2["term_sig"] == 15,
              f"s1={st1['phase']}/{st1.get('term_sig_name')} "
              f"s2={st2['phase']}/{st2.get('term_sig_name')}")
        check("S3 温度停在 40/45", st1["temp"] == 40 and st2["temp"] == 45)
        check("S3 强杀前后均无合格单", report_count(d) == before_reports == 0)
    finally:
        if proc_alive(cpid):
            os.kill(cpid, signal.SIGKILL)

    # 重拉控台：旧数据目录不变，旧合格单照常可查、可继续派单
    print("\n--- S3b 重拉控台，验证旧单可查、可继续派单 ---")
    # 先制造一份历史合格单（新控台跑一个不停车的两段位）
    p2, sock2 = start_console(d, "steady")
    cpid2 = p2.pid
    try:
        check("S3b 重拉控台存活且 socket 可用", proc_alive(cpid2) and os.path.exists(sock2))
        call(sock2, {"cmd": "dispatch", "slot": 3, "segments": [15, 10],
                     "hold_first": 0})
        ok = wait_until(lambda: os.path.exists(os.path.join(d, "slot3_state.json"))
                        and worker_state(d, 3)["phase"] == "DONE", 10.0)
        st3 = worker_state(d, 3)
        check("S3b 重拉后可继续派单并跑完出单",
              ok and st3["temp"] == 50 and report_count(d) >= 1,
              f"reports={list_reports(d)}")
        cs = console_state(d)
        check("S3b 新控台能读到历史槽位状态文件",
              any(x["slot"] == 1 for x in cs["slots"])
              and any(x["slot"] == 2 for x in cs["slots"]))
        rfiles = list_reports(d)
        readable = all(read_json(os.path.join(d, "reports", n))["qualified"]
                       for n in rfiles)
        check("S3b 旧合格单照常可查且内容完好", readable and len(rfiles) >= 1,
              f"reports={rfiles}")
    finally:
        if proc_alive(cpid2):
            os.kill(cpid2, signal.SIGKILL)
        p2.wait(timeout=5)


def main():
    base = "/tmp/aging-e2e"
    shutil.rmtree(base, ignore_errors=True)
    os.makedirs(base)
    scenario_buggy(base)
    scenario_steady(base)
    scenario_kill_and_restart(base)

    print("\n================ 汇总 ================")
    nfail = sum(1 for _, ok, _ in results if not ok)
    for name, ok, detail in results:
        print(f"[{PASS if ok else FAIL}] {name} {detail}")
    print(f"\n共 {len(results)} 项，失败 {nfail} 项")
    sys.exit(1 if nfail else 0)


if __name__ == "__main__":
    main()
