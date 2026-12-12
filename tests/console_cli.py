#!/usr/bin/env python3
"""控台 UNIX socket 命令行小工具：python3 console_cli.py SOCK 命令 JSON"""
import json
import socket
import sys


def call(sock_path, payload):
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.settimeout(30)
    s.connect(sock_path)
    s.sendall((json.dumps(payload) + "\n").encode())
    chunks = []
    while True:
        d = s.recv(65536)
        if not d:
            break
        chunks.append(d)
    s.close()
    return b"".join(chunks).decode().strip()


def main():
    sock_path = sys.argv[1]
    payload = json.loads(sys.argv[2])
    print(call(sock_path, payload))


if __name__ == "__main__":
    main()
