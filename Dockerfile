# 排障网页镜像：在容器内编译本地 Linux ELF（控台 + 槽位子进程），再跑 Web 后端。
# 仅用 gcc + python3 标准库，无第三方运行时依赖。
FROM gcc:14-bookworm AS build
WORKDIR /src
COPY src/ ./src/
RUN mkdir -p bin && \
    gcc -O2 -Wall -Wextra -pthread src/aging_console.c -o bin/aging_console && \
    gcc -O2 -Wall -Wextra src/slot_worker.c -o bin/slot_worker

FROM python:3.12-slim-bookworm
WORKDIR /app
# procps 提供 pgrep（孤儿进程检查）；procfs、prctl 在宿主机内核上原生可用
RUN apt-get update && apt-get install -y --no-install-recommends procps \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/bin ./bin
COPY web ./web
ENV AGING_DATA_DIR=/app/data \
    WEB_PORT=8080 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
RUN mkdir -p /app/data
EXPOSE 8080
# -I 隔离：忽略环境变量/当前目录注入，避免不可信数据目录里的同名模块被 import
CMD ["python3", "-I", "web/app.py"]
