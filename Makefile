.PHONY: all build run test clean docker-up docker-down fmt

CC      := gcc
CFLAGS  ?= -O2 -Wall -Wextra
SRC     := src
BIN     := bin

all: build

build: $(BIN)/aging_console $(BIN)/slot_worker

$(BIN):
	mkdir -p $(BIN)

$(BIN)/aging_console: $(SRC)/aging_console.c | $(BIN)
	$(CC) $(CFLAGS) -pthread $< -o $@

$(BIN)/slot_worker: $(SRC)/slot_worker.c | $(BIN)
	$(CC) $(CFLAGS) $< -o $@

# 本地直接跑排障网页（无需 Docker）
run: build
	python3 -I web/app.py

# 端到端三场景测试（故障复现 / 稳态联动 / 强杀急停+重拉）
test: build
	python3 -I tests/e2e_scenarios.py

# 任务书事故记录回归（SIGHUP@40 对账 / 重拉持久化 / 代次围栏 / 原因未知 / 完检链路）
test-incident: build
	python3 -I tests/incident_records_e2e.py

docker-up:
	docker compose up --build -d

docker-down:
	docker compose down

clean:
	rm -rf $(BIN) data/*
