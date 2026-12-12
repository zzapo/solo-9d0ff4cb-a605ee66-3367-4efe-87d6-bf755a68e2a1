/*
 * slot_worker.c —— 老化架槽位子进程（本地 Linux ELF）
 *
 * 职责：
 *   - 启动时通过 prctl(PR_SET_PDEATHSIG, SIGTERM) 挂上"父退急停"。
 *   - 按两段（或多段）升温曲线跑温度：初温 25，逐段叠加温升。
 *   - 首段到温后进入 HOLD 停检，等待控台放行（gate 文件出现）。
 *   - 每 100ms 原子写一次自身状态 JSON，供排障网页读取。
 *   - 收到终止信号时 100ms 内落盘 ESTOP（实收信号、停在多少度），不出合格单。
 *   - 全部段位跑完才写合格单并以 0 退出。
 */
#define _GNU_SOURCE
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

/* 路径均走定长缓冲 + snprintf 安全截断，运行期为短路径，抑制理论截断告警 */
#pragma GCC diagnostic ignored "-Wformat-truncation"

#define TICK_MS        100
#define HEAT_TICKS     20                 /* 每段升温 20 拍 ≈ 2 秒 */
#define MAX_SEG        8
#define PATH_LEN       512

#ifndef PR_SET_NAME
#define PR_SET_NAME    15
#endif

#define gettid() ((pid_t)syscall(SYS_gettid))

static volatile sig_atomic_t g_sig = 0;
static void on_term(int sig) { g_sig = sig; }   /* 仅置位，主循环安全落盘 */

enum { PHASE_HEAT1 = 0, PHASE_HOLD, PHASE_HEAT2, PHASE_DONE, PHASE_ESTOP };
static const char *PHASE_NAME[] = { "HEAT1", "HOLD", "HEAT2", "DONE", "ESTOP" };

struct worker {
    int  slot;
    int  init_temp;
    int  nseg;
    int  segments[MAX_SEG];
    int  targets[MAX_SEG];
    char state_path[PATH_LEN];
    char gate_path[PATH_LEN];
    char report_dir[PATH_LEN];
    int  ready_fd;                 /* 握手管道：prctl 完成后写一个字节 */
    int  hold_first;               /* 首段到温后是否停检等放行 */
    int  phase;
    int  temp;
    int  term_sig;
    int  exit_code;
    char report_path[PATH_LEN];
};

static long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static const char *sig_name(int sig) {
    switch (sig) {
        case SIGHUP:  return "SIGHUP";
        case SIGINT:  return "SIGINT";
        case SIGQUIT: return "SIGQUIT";
        case SIGKILL: return "SIGKILL";
        case SIGTERM: return "SIGTERM";
        default:      return "SIGOTHER";
    }
}

static void atomic_write(const char *path, const char *tmp_suffix, const char *body) {
    char tmp[PATH_LEN];
    snprintf(tmp, sizeof(tmp), "%s%s", path, tmp_suffix);
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return;
    size_t len = strlen(body), off = 0;
    while (off < len) {
        ssize_t n = write(fd, body + off, len - off);
        if (n <= 0) break;
        off += (size_t)n;
    }
    fsync(fd);
    close(fd);
    rename(tmp, path);
}

static void write_state(struct worker *w) {
    char body[2048];
    int n = snprintf(body, sizeof(body),
        "{\"slot\":%d,\"pid\":%d,\"ppid\":%d,\"comm\":\"slot-worker\","
        "\"phase\":\"%s\",\"temp\":%d,\"init_temp\":%d,\"segments\":[",
        w->slot, (int)getpid(), (int)getppid(), PHASE_NAME[w->phase], w->temp,
        w->init_temp);
    for (int i = 0; i < w->nseg && n < (int)sizeof(body) - 200; i++)
        n += snprintf(body + n, sizeof(body) - n, "%s%d", i ? "," : "", w->segments[i]);
    n += snprintf(body + n, sizeof(body) - n, "],\"targets\":[");
    for (int i = 0; i < w->nseg && n < (int)sizeof(body) - 400; i++)
        n += snprintf(body + n, sizeof(body) - n, "%s%d", i ? "," : "", w->targets[i]);
    if (w->phase == PHASE_ESTOP)
        n += snprintf(body + n, sizeof(body) - n,
            "],\"alive\":false,\"term_sig\":%d,\"term_sig_name\":\"%s\","
            "\"exit_code\":%d,\"report\":null,\"updated_at_ms\":%ld}\n",
            w->term_sig, sig_name(w->term_sig), w->exit_code, now_ms());
    else if (w->phase == PHASE_DONE)
        n += snprintf(body + n, sizeof(body) - n,
            "],\"alive\":false,\"term_sig\":null,\"term_sig_name\":null,"
            "\"exit_code\":0,\"report\":\"%s\",\"updated_at_ms\":%ld}\n",
            w->report_path, now_ms());
    else
        n += snprintf(body + n, sizeof(body) - n,
            "],\"alive\":true,\"term_sig\":null,\"term_sig_name\":null,"
            "\"exit_code\":null,\"report\":null,\"updated_at_ms\":%ld}\n",
            now_ms());
    atomic_write(w->state_path, ".tmp", body);
}

static void write_report(struct worker *w) {
    char name[PATH_LEN];
    snprintf(name, sizeof(name), "%s/slot%d-%ld.json", w->report_dir, w->slot, now_ms());
    char body[1536];
    int n = snprintf(body, sizeof(body),
        "{\"report_id\":\"slot%d-%ld\",\"slot\":%d,\"qualified\":true,"
        "\"init_temp\":%d,\"final_temp\":%d,\"worker_pid\":%d,\"console_pid\":%d,"
        "\"segments\":[", w->slot, now_ms(), w->slot, w->init_temp, w->temp,
        (int)getpid(), (int)getppid());
    for (int i = 0; i < w->nseg; i++)
        n += snprintf(body + n, sizeof(body) - n, "%s%d", i ? "," : "", w->segments[i]);
    n += snprintf(body + n, sizeof(body) - n, "],\"targets\":[");
    for (int i = 0; i < w->nseg; i++)
        n += snprintf(body + n, sizeof(body) - n, "%s%d", i ? "," : "", w->targets[i]);
    snprintf(body + n, sizeof(body) - n,
        "],\"issued_at_ms\":%ld,\"note\":\"aging-rack qualified report\"}\n",
        now_ms());
    atomic_write(name, ".tmp", body);
    snprintf(w->report_path, sizeof(w->report_path), "%s", name);
}

static void sleep_tick(struct worker *w) {
    struct timespec ts = { TICK_MS / 1000, (TICK_MS % 1000) * 1000000L };
    nanosleep(&ts, NULL);
    write_state(w);
}

static void heat_segment(struct worker *w, int seg_idx) {
    int start = w->temp;
    int span = w->segments[seg_idx];
    for (int tick = 1; tick <= HEAT_TICKS; tick++) {
        if (g_sig) return;
        w->temp = start + span * tick / HEAT_TICKS;
        w->phase = (seg_idx == 0) ? PHASE_HEAT1 : PHASE_HEAT2;
        sleep_tick(w);
    }
    w->temp = w->targets[seg_idx];   /* 段位末温度取整到目标值 */
    write_state(w);
}

static void usage(const char *p) {
    fprintf(stderr,
        "usage: %s --slot N --init T --segments a,b[,...] --state F "
        "--gate F --reports DIR --ready-fd N\n", p);
    exit(2);
}

int main(int argc, char **argv) {
    struct worker w;
    memset(&w, 0, sizeof(w));
    w.slot = 1; w.init_temp = 25; w.ready_fd = -1;
    const char *seg_arg = NULL;

    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--slot") && i + 1 < argc)       w.slot = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--init") && i + 1 < argc)  w.init_temp = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--segments") && i + 1 < argc) seg_arg = argv[++i];
        else if (!strcmp(argv[i], "--state") && i + 1 < argc)
            snprintf(w.state_path, sizeof(w.state_path), "%s", argv[++i]);
        else if (!strcmp(argv[i], "--gate") && i + 1 < argc)
            snprintf(w.gate_path, sizeof(w.gate_path), "%s", argv[++i]);
        else if (!strcmp(argv[i], "--reports") && i + 1 < argc)
            snprintf(w.report_dir, sizeof(w.report_dir), "%s", argv[++i]);
        else if (!strcmp(argv[i], "--ready-fd") && i + 1 < argc)
            w.ready_fd = atoi(argv[++i]);
        else if (!strcmp(argv[i], "--hold-first") && i + 1 < argc)
            w.hold_first = atoi(argv[++i]);
        else usage(argv[0]);
    }
    if (!seg_arg || !w.state_path[0] || !w.gate_path[0] || !w.report_dir[0])
        usage(argv[0]);

    /* ---- 父退急停：父（创建本进程的线程）终止即收 SIGTERM ---- */
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_term;
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);
    prctl(PR_SET_PDEATHSIG, SIGTERM);
    prctl(PR_SET_NAME, "slot-worker");

    /* 解析温升段并推算各段目标温度（初温 25 起步累计） */
    char *copy = strdup(seg_arg);
    char *save = NULL, *tok;
    w.temp = w.init_temp;
    while ((tok = strtok_r(copy, ",", &save)) && w.nseg < MAX_SEG) {
        w.segments[w.nseg] = atoi(tok);
        w.temp += w.segments[w.nseg];
        w.targets[w.nseg] = w.temp;
        w.nseg++;
        copy = NULL;
    }
    free(copy);
    w.temp = w.init_temp;
    unlink(w.gate_path);

    /* 握手：告诉控台 pdeath 已安装完毕，接单线程此刻退出才无竞态 */
    if (w.ready_fd >= 0) { (void)write(w.ready_fd, "R", 1); close(w.ready_fd); }

    write_state(&w);

    for (int seg = 0; seg < w.nseg; seg++) {
        heat_segment(&w, seg);
        if (g_sig) break;

        /* 首段到温后停检，等待控台放行（hold_first=0 时两段连跑） */
        if (seg == 0 && w.nseg > 1 && w.hold_first) {
            w.phase = PHASE_HOLD;
            write_state(&w);
            while (access(w.gate_path, F_OK) != 0) {
                if (g_sig) break;
                sleep_tick(&w);
            }
            if (g_sig) break;
        }
    }

    if (g_sig) {
        w.phase = PHASE_ESTOP;
        w.term_sig = (int)g_sig;
        w.exit_code = 128 + w.term_sig;
        write_state(&w);                 /* 急停：只留未完检状态，绝不出合格单 */
        _exit(w.exit_code);
    }

    w.phase = PHASE_DONE;
    w.temp = w.targets[w.nseg - 1];
    write_report(&w);                    /* 全部段位合格才出单 */
    write_state(&w);
    _exit(0);
}
