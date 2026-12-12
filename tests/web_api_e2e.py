#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""通过 HTTP API 验证 steady 并发 -> 网页强杀 -> 重拉可查 全链路。"""
import json
import os
import signal
import subprocess
import sys
import time
import urllib.request

PORT = "8097"
DATA = "/tmp/aging-web3"
os.environ["AGING_DATA_DIR"] = DATA
os.environ["WEB_PORT"] = PORT


def post(path, obj=None):
    req = urllib.request.Request(
        "http://127.0.0.1:" + PORT + path,
        data=json.dumps(obj or {}).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    return json.load(urllib.request.urlopen(req, timeout=35))


def get(path):
    return json.load(urllib.request.urlopen("http://127.0.0.1:" + PORT + path,
                                            timeout=10))


def main():
    subprocess.run(["rm", "-rf", DATA], check=True)
    web = subprocess.Popen(
        [sys.executable, "-I", "web/app.py"],
        stdout=open("/tmp/web3.log", "wb"), stderr=subprocess.STDOUT)
    try:
        for _ in range(40):
            try:
                get("/api/health")
                break
            except Exception:
                time.sleep(0.1)

        print("start steady:", post("/api/console/start", {"mode": "steady"}))
        import concurrent.futures
        with concurrent.futures.ThreadPoolExecutor(2) as ex:
            f1 = ex.submit(post, "/api/dispatch",
                           {"slot": 1, "segments": [15, 10], "hold_first": 1})
            f2 = ex.submit(post, "/api/dispatch",
                           {"slot": 2, "segments": [20, 15], "hold_first": 1})
            print("dispatch1:", f1.result())
            print("dispatch2:", f2.result())

        time.sleep(3)
        s = get("/api/snapshot")
        print("at first seg slots:",
              [(x["slot"], x["phase"], x["temp"], x["alive"]) for x in s["slots"]])
        print("stable threads:", s["console"]["state"]["thread_alive_count"])
        print("acceptors alive:", [a["alive"] for a in s["console"]["state"]["acceptors"]])
        print("reports:", len(s["reports"]))

        t0 = time.time()
        print("kill:", post("/api/console/kill"))
        time.sleep(1.2)
        s = get("/api/snapshot")
        print("after kill elapsed %.2fs" % (time.time() - t0))
        print("console running:", s["console"]["running"])
        print("slots:", [(x["slot"], x["phase"], x["temp"], x["alive"],
                          x.get("term_sig_name"), x["proc_alive"]) for x in s["slots"]])
        print("slot_workers in proc table:", s["proc_view"]["slot_workers"])
        print("reports:", len(s["reports"]))

        print("restart:", post("/api/console/start", {"mode": "steady"}))
        time.sleep(0.6)
        s = get("/api/snapshot")
        print("new console pid:", s["console"]["pid"])
        print("history slots loaded:",
              [(x["slot"], x["alive"], x["term_sig"]) for x in s["slots"]])
    finally:
        if web.poll() is None:
            web.send_signal(signal.SIGTERM)
        web.wait(timeout=5)
        subprocess.run(["pkill", "-9", "-f", "aging_console"], check=False)
        subprocess.run(["pkill", "-9", "slot-worker"], check=False)


if __name__ == "__main__":
    main()
