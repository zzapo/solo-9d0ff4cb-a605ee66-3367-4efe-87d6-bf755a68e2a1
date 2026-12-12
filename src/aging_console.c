/*
 * aging_console.c —— 老化架控台（本地 Linux ELF，双模式）
 *
 * --mode buggy（原样复现）：
 *   每次派单由新创建的"短命接单线程"直接 fork+exec 槽位子进程。
 *   子进程的 prctl(PR_SET_PDEATHSIG) 绑定到该接单线程；
 *   接单线程一退，控台主线程仍活着，子进程却被 SIGTERM 急停。
 *
 * --mode steady（稳态联动）：
 *   启动即拉起一个与控台同生命周期的常驻"槽位监督线程"，
 *   所有子进程都由该监督线程 fork。短命接单线程只负责接单转交，
 *   派完即退、不留驻；监督线程不退出，所以在途子进程不会被误杀。
 *   控台主进程被强杀时监督线程随之消亡，子进程 1 秒内被 pdeath 急停。
 *
 * 对外：UNIX 数据报/流套接字 DIR/console.sock，行分隔 JSON。
 */
#define _GNU_SOURCE
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

/*
 * 所有路径拼接均使用定长缓冲 + snprintf 安全截断，运行期数据目录为短路径，
 * 不存在真实溢出；仅抑制 GCC 对“理论最大输入长度”的静态截断告警。
 */
#pragma GCC diagnostic ignored "-Wformat-truncation"

#define PATH_LEN     512
#define MAX_SLOTS    16
#define MAX_EVENTS   100
#define MAX_ACCEPT   64
#define MAX_ORDERS   256
#define LINE_MAX     65536
#define REASON_LEN   160
#define PHASE_LEN    16

#define gettid() ((pid_t)syscall(SYS_gettid))

/* 极简 JSON 整型取值（定义在命令处理一节），工单账本装载也要用 */
static int json_get_int(const char *j, const char *key, int dflt);
/* 毫秒时间戳超过 32 位 int，必须用 long/strtol 解析 */
static long json_get_long(const char *j, const char *key, long dflt);

struct slot {
    int  used;
    int  slot;
    int  alive;
    pid_t worker_pid;
    int  exit_code;
    int  term_sig;
    long order_seq;          /* 当前卡片对应的派单代次（order seq），用于退出回报围栏 */
    long started_at;
    char state_path[PATH_LEN];
    char gate_path[PATH_LEN];
};

struct acceptor {
    pid_t tid;
    int   slot;
    int   alive;
    long  created_at;
    long  exited_at;
};

struct event { long ts; char text[256]; };

/* 一笔派单（一个槽位的一次工单）的持久化记录；orders/order-<seq>.json 原子落盘 */
enum order_status {
    ORD_RUNNING = 0,         /* 子进程在途，尚未观测到终态 */
    ORD_EXITED_SIGNAL,       /* waitpid / worker 状态文件确认被信号终止 */
    ORD_EXITED_CODE,         /* waitpid 确认普通退出（带退出码） */
    ORD_COMPLETED,           /* 全部段位跑完并出具合格单 */
    ORD_UNKNOWN              /* 进程已消失，但控台与子进程两侧都没留下退出原因 */
};

struct order {
    int  used;
    long seq;                /* 全局单调派单序号，即 order_id（持久化，重拉不复用） */
    int  slot;
    int  mode_buggy;
    int  nseg;
    int  segments[8];
    int  targets[8];
    int  hold_first;
    pid_t worker_pid;       /* 本次派单实际拉起的子进程号 */
    long created_at_ms;
    long spawned_at_ms;
    long ended_at_ms;
    int  status;
    int  term_sig;
    int  exit_code;
    int  last_temp;          /* 最后实测温度（死亡时冻结在最后一拍） */
    char phase[PHASE_LEN];
    int  inspection;         /* 0=未完检 1=已完检 */
    char report_path[PATH_LEN];
    char report_name[128];
    char reason[REASON_LEN]; /* 面向值班员的退出原因（中文） */
    char file[PATH_LEN];
    int  missing_streak;     /* 进程不在且无原因的连续观测次数（仅内存，去抖） */
};

struct spawn_req {
    int  slot;
    int  nseg;
    int  segments[8];
    int  hold_first;
    int  result_ok;
    char result_msg[256];
    long order_seq;           /* spawn_worker 建单后回填，供 conn 回复 */
    pid_t worker_pid;
    pthread_mutex_t lock;
    pthread_cond_t  spawned;   /* conn 线程等 spawn 结果（唯一等待者） */
    int  finished;             /* spawn 是否完成（lock 保护） */
    int  refs;                 /* 引用计数：conn + acceptor（+ 监督线程管道在途） */
};

struct accept_arg { struct spawn_req *req; int is_buggy; };

/* spawn_req 引用计数：conn 线程与 acceptor 各持一引用，归零才销毁 */
static struct spawn_req *req_ref(struct spawn_req *r) {
    pthread_mutex_lock(&r->lock);
    r->refs++;
    pthread_mutex_unlock(&r->lock);
    return r;
}

static void req_unref(struct spawn_req *r) {
    pthread_mutex_lock(&r->lock);
    int last = (--r->refs == 0);
    pthread_mutex_unlock(&r->lock);
    if (last) {
        pthread_cond_destroy(&r->spawned);
        pthread_mutex_destroy(&r->lock);
        free(r);
    }
}

static struct {
    char mode[16];
    char data_dir[PATH_LEN];
    char worker_bin[PATH_LEN];
    char sock_path[PATH_LEN];
    char state_path[PATH_LEN];
    char report_dir[PATH_LEN];
    char order_dir[PATH_LEN];
    char event_log_path[PATH_LEN];

    pthread_mutex_t lock;
    struct slot slots[MAX_SLOTS];
    struct acceptor accepts[MAX_ACCEPT];
    struct event events[MAX_EVENTS];
    struct order orders[MAX_ORDERS];
    long next_order_seq;
    int n_events;

    pid_t main_tid;
    pid_t supervisor_tid;
    int   sup_qfd;                 /* 监督线程请求管道读端 */
    int   sup_wfd;                 /* 监督线程请求管道写端（接单线程投递请求） */

    int   listen_fd;
} G;

/* ---------------- 通用工具 ---------------- */

static long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* 定义在“状态落盘”一节，事件日志追加时也要用 */
static void json_escape(char *dst, size_t dstsz, const char *src);

/* 事件同时追加到 data-dir/events.log（每行一条 JSON），重拉控台后可回填事件流 */
static void event_log_append_locked(const struct event *e) {
    if (!G.event_log_path[0]) return;
    char esc[600];
    json_escape(esc, sizeof(esc), e->text);
    char line[768];
    int ln = snprintf(line, sizeof(line), "{\"at_ms\":%ld,\"text\":\"%s\"}\n",
                      e->ts, esc);
    if (ln <= 0) return;
    if (ln >= (int)sizeof(line)) ln = (int)sizeof(line) - 1;
    int fd = open(G.event_log_path, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd < 0) return;
    (void)write(fd, line, (size_t)ln);
    close(fd);
}

static void evf_emit_locked(const char *fmt, va_list ap) {
    struct event *e = &G.events[G.n_events % MAX_EVENTS];
    e->ts = now_ms();
    vsnprintf(e->text, sizeof(e->text), fmt, ap);
    G.n_events++;
    event_log_append_locked(e);
}

static void evf(const char *fmt, ...) {
    pthread_mutex_lock(&G.lock);
    va_list ap; va_start(ap, fmt);
    evf_emit_locked(fmt, ap);
    va_end(ap);
    pthread_mutex_unlock(&G.lock);
}

/* 调用方已持有 G.lock 时使用，避免对非递归锁二次加锁而自死锁 */
static void evf_locked(const char *fmt, ...) {
    va_list ap; va_start(ap, fmt);
    evf_emit_locked(fmt, ap);
    va_end(ap);
}

static void atomic_write(const char *path, const char *body) {
    char tmp[PATH_LEN + 16];
    snprintf(tmp, sizeof(tmp), "%s.tmp", path);
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return;
    size_t len = strlen(body), off = 0;
    while (off < len) {
        ssize_t n = write(fd, body + off, len - off);
        if (n <= 0) break;
        off += (size_t)n;
    }
    fsync(fd); close(fd);
    rename(tmp, path);
}

static int tid_alive(pid_t tid) {
    char p[64];
    snprintf(p, sizeof(p), "/proc/self/task/%d", (int)tid);
    struct stat st;
    return stat(p, &st) == 0;
}

/* 读槽位状态文件里的整型字段；布尔 true/false 归一为 1/0（极简解析） */
static int worker_json_int(const char *path, const char *key, int dflt) {
    int fd = open(path, O_RDONLY);
    if (fd < 0) return dflt;
    char buf[8192];
    ssize_t rn = read(fd, buf, sizeof(buf) - 1);
    close(fd);
    if (rn <= 0) return dflt;
    buf[rn] = 0;
    char pat[64];
    snprintf(pat, sizeof(pat), "\"%s\"", key);
    char *p = strstr(buf, pat);
    if (!p) return dflt;
    p = strchr(p + strlen(pat), ':');
    if (!p) return dflt;
    p++;
    while (*p == ' ' || *p == '\t') p++;
    if (!strncmp(p, "true", 4)) return 1;
    if (!strncmp(p, "false", 5)) return 0;
    if (*p < '0' || *p > '9') return dflt;
    return atoi(p);
}

/* 读槽位状态文件里的 phase 字符串，返回是否等于 want */
static int worker_phase_is(const char *path, const char *want) {
    int fd = open(path, O_RDONLY);
    if (fd < 0) return 0;
    char buf[8192];
    ssize_t rn = read(fd, buf, sizeof(buf) - 1);
    close(fd);
    if (rn <= 0) return 0;
    buf[rn] = 0;
    char *p = strstr(buf, "\"phase\":\"");
    if (!p) return 0;
    p += strlen("\"phase\":\"");
    size_t wl = strlen(want);
    return strncmp(p, want, wl) == 0 && p[wl] == '"';
}

/* 读小文件全文（调用方保证 buf 容量），NUL 结尾 */
static int read_file_all(const char *path, char *buf, size_t sz) {
    int fd = open(path, O_RDONLY);
    if (fd < 0) return -1;
    ssize_t rn = read(fd, buf, sz - 1);
    close(fd);
    if (rn < 0) return -1;
    buf[rn] = 0;
    return (int)rn;
}

/* 从一段 JSON 文本中取 "key":"value" 的字符串值（本程序写出的内容无转义歧义） */
static int json_get_str(const char *j, const char *key, char *out, size_t outsz) {
    char pat[80];
    snprintf(pat, sizeof(pat), "\"%s\"", key);
    const char *p = strstr(j, pat);
    if (!p) return -1;
    p = strchr(p + strlen(pat), ':');
    if (!p) return -1;
    p++;
    while (*p == ' ' || *p == '\t') p++;
    if (*p != '"') return -1;
    p++;
    size_t k = 0;
    while (*p && *p != '"' && k + 1 < outsz) {
        if (*p == '\\' && p[1]) { p++; if (k + 1 < outsz) out[k++] = *p; }
        else out[k++] = *p;
        p++;
    }
    out[k] = 0;
    return 0;
}

static int json_file_str(const char *path, const char *key, char *out, size_t outsz) {
    char buf[8192];
    if (read_file_all(path, buf, sizeof(buf)) < 0) return -1;
    return json_get_str(buf, key, out, outsz);
}

static const char *signal_name_c(int sig) {
    switch (sig) {
        case SIGHUP:  return "SIGHUP";
        case SIGINT:  return "SIGINT";
        case SIGQUIT: return "SIGQUIT";
        case SIGKILL: return "SIGKILL";
        case SIGTERM: return "SIGTERM";
        default:      return "SIGOTHER";
    }
}

static const char *order_status_name(int st) {
    switch (st) {
        case ORD_RUNNING:        return "running";
        case ORD_EXITED_SIGNAL:  return "exited_signal";
        case ORD_EXITED_CODE:    return "exited_code";
        case ORD_COMPLETED:      return "completed";
        case ORD_UNKNOWN:        return "exited_unknown";
        default:                 return "unknown";
    }
}

/*
 * 控台重拉时扫描 data-dir，把历史槽位状态（含上次强杀遗留的 ESTOP）
 * 重新装载进内存，使旧记录/旧合格单在新控台上照常可查。
 */
static void load_slot_history(void) {
    DIR *d = opendir(G.data_dir);
    if (!d) return;
    struct dirent *de;
    pthread_mutex_lock(&G.lock);
    while ((de = readdir(d))) {
        int slot;
        if (sscanf(de->d_name, "slot%d_state.json", &slot) != 1)
            continue;
        char sp[PATH_LEN], gp[PATH_LEN];
        snprintf(sp, sizeof(sp), "%s/%s", G.data_dir, de->d_name);
        snprintf(gp, sizeof(gp), "%s/gate_slot%d", G.data_dir, slot);
        int alive = worker_json_int(sp, "alive", 0);
        int wpid = worker_json_int(sp, "pid", -1);
        int term = worker_json_int(sp, "term_sig", 0);
        int ecode = worker_json_int(sp, "exit_code", -1);
        int idx = slot % MAX_SLOTS;
        struct slot *s = &G.slots[idx];
        /* 已有工单账本重建出的当前代次卡片时，不以旧 worker 文件覆盖 */
        if (s->used && s->slot == slot) continue;
        /* 仅当该进程已不在（重拉场景）才标记为历史；活着的不覆盖 */
        int still = (wpid > 0 && kill((pid_t)wpid, 0) == 0);
        s->used = 1; s->slot = slot;
        snprintf(s->state_path, sizeof(s->state_path), "%s", sp);
        snprintf(s->gate_path, sizeof(s->gate_path), "%s", gp);
        s->worker_pid = (pid_t)wpid;
        s->alive = alive && still;
        if (!s->alive) {
            s->exit_code = ecode;
            s->term_sig = term;
        }
    }
    closedir(d);
    pthread_mutex_unlock(&G.lock);
}

/*
 * 重拉控台时回填 events.log 中最近 MAX_EVENTS 条事件，
 * 使“信号 1 终止”这类控台事件在重拉后仍可在事件流里看到。
 * 仅在启动早期、工作线程创建前调用，无需加锁。
 */
static void load_events(void) {
    if (!G.event_log_path[0]) return;
    int fd = open(G.event_log_path, O_RDONLY);
    if (fd < 0) return;
    off_t sz = lseek(fd, 0, SEEK_END);
    size_t cap = 262144;                 /* 最多回读最后 256KB */
    char *buf = malloc(cap + 1);
    if (!buf) { close(fd); return; }
    off_t start = sz > (off_t)cap ? sz - (off_t)cap : 0;
    if (lseek(fd, start, SEEK_SET) < 0) { free(buf); close(fd); return; }
    ssize_t rn = read(fd, buf, cap);
    close(fd);
    if (rn <= 0) { free(buf); return; }
    buf[rn] = 0;
    /* 按行切分，收集所有完整行，最后只取 MAX_EVENTS 条 */
    char *lines[MAX_EVENTS];
    int nlines = 0;
    char *save = NULL;
    char *tok = strtok_r(buf, "\n", &save);
    while (tok) {
        if (strstr(tok, "\"text\"")) {
            if (nlines < MAX_EVENTS) lines[nlines++] = tok;
            else { memmove(lines, lines + 1, (MAX_EVENTS - 1) * sizeof(char *));
                   lines[MAX_EVENTS - 1] = tok; }
        }
        tok = strtok_r(NULL, "\n", &save);
    }
    G.n_events = 0;
    for (int i = 0; i < nlines; i++) {
        struct event *e = &G.events[G.n_events % MAX_EVENTS];
        long at = 0;
        char *p = strstr(lines[i], "\"at_ms\":");
        if (p) { p += 8; while (*p == ' ' || *p == ':') p++; at = atol(p); }
        char text[256] = {0};
        json_get_str(lines[i], "text", text, sizeof(text));
        e->ts = at;
        snprintf(e->text, sizeof(e->text), "%s", text);
        G.n_events++;
    }
    free(buf);
}

/* 统计稳定工作线程（排除每连接短命的 conn-handler，避免计数抖动） */
static int count_threads(void) {
    DIR *d = opendir("/proc/self/task");
    if (!d) return -1;
    int n = 0;
    struct dirent *de;
    while ((de = readdir(d))) {
        if (de->d_name[0] == '.') continue;
        char cp[320], comm[32] = {0};
        snprintf(cp, sizeof(cp), "/proc/self/task/%s/comm", de->d_name);
        int fd = open(cp, O_RDONLY);
        if (fd >= 0) {
            ssize_t rn = read(fd, comm, sizeof(comm) - 1);
            close(fd);
            if (rn > 0) comm[strcspn(comm, "\n")] = 0;
        }
        if (strcmp(comm, "conn-handler") != 0) n++;
    }
    closedir(d);
    return n;
}

/* 含短命连接线程在内的真实线程总数（供页面展示系统全貌） */
static int count_all_threads(void) {
    DIR *d = opendir("/proc/self/task");
    if (!d) return -1;
    int n = 0;
    struct dirent *de;
    while ((de = readdir(d))) if (de->d_name[0] != '.') n++;
    closedir(d);
    return n;
}

/* ---------------- 状态落盘 ---------------- */

static void json_escape(char *dst, size_t dstsz, const char *src) {
    size_t k = 0;
    for (const char *q = src; *q && k + 2 < dstsz; q++) {
        if (*q == '"' || *q == '\\') { dst[k++] = '\\'; dst[k++] = *q; }
        else dst[k++] = *q;
    }
    dst[k] = 0;
}

#define STATE_BODY_SZ 32768

/* 带夹取的拼接：永远不越界，n 只反映实际写入位置 */
static void jput(char *body, size_t *np, const char *fmt, ...) {
    size_t n = *np;
    if (n >= STATE_BODY_SZ - 1) return;
    va_list ap; va_start(ap, fmt);
    int w = vsnprintf(body + n, STATE_BODY_SZ - n, fmt, ap);
    va_end(ap);
    if (w < 0) return;
    size_t room = STATE_BODY_SZ - 1 - n;
    *np = n + ((size_t)w < room ? (size_t)w : room);
}

/* ---------------- 派单工单（order）：持久化账本 + 代次围栏 ---------------- */

static struct order *order_find_seq_locked(long seq) {
    for (int i = 0; i < MAX_ORDERS; i++)
        if (G.orders[i].used && G.orders[i].seq == seq) return &G.orders[i];
    return NULL;
}

/* 按子进程号找工单：waitpid 回报可能滞后于同槽下一笔派单，
 * 必须定位到“这一笔”自己的工单，绝不能按槽位覆盖当前卡片。 */
static struct order *order_find_by_pid_locked(pid_t pid) {
    struct order *best = NULL;
    for (int i = 0; i < MAX_ORDERS; i++) {
        struct order *o = &G.orders[i];
        if (!o->used || o->worker_pid != pid) continue;
        if (o->status == ORD_RUNNING) return o;   /* 死亡瞬间在途的那一笔 */
        if (!best || o->seq > best->seq) best = o;
    }
    return best;
}

/* 某槽位当前代次（序号最大）的工单 —— 槽位卡只渲染它 */
static struct order *order_current_for_slot_locked(int slot) {
    struct order *best = NULL;
    for (int i = 0; i < MAX_ORDERS; i++) {
        struct order *o = &G.orders[i];
        if (!o->used || o->slot != slot) continue;
        if (!best || o->seq > best->seq) best = o;
    }
    return best;
}

static void order_build_reason_locked(struct order *o) {
    switch (o->status) {
        case ORD_EXITED_SIGNAL:
            snprintf(o->reason, sizeof(o->reason), "因 %s 退出（信号 %d）",
                     signal_name_c(o->term_sig ? o->term_sig : 0), o->term_sig);
            break;
        case ORD_EXITED_CODE:
            if (o->exit_code > 128)
                snprintf(o->reason, sizeof(o->reason), "因 %s 退出（信号 %d）",
                         signal_name_c(o->exit_code - 128), o->exit_code - 128);
            else
                snprintf(o->reason, sizeof(o->reason), "子进程退出（exit=%d）",
                         o->exit_code);
            break;
        case ORD_COMPLETED:
            snprintf(o->reason, sizeof(o->reason), "全部段位完成，已出具合格单");
            break;
        case ORD_UNKNOWN:
            snprintf(o->reason, sizeof(o->reason), "已退出，原因未知");
            break;
        default:
            snprintf(o->reason, sizeof(o->reason), "进程存活");
            break;
    }
}

/* 工单原子落盘（临时文件 + rename），重拉控台后记录完整保留 */
static void order_persist_locked(struct order *o) {
    char body[STATE_BODY_SZ];
    size_t n = 0;
    char reason_esc[REASON_LEN * 2 + 8], name_esc[160], path_esc[PATH_LEN * 2 + 8];
    json_escape(reason_esc, sizeof(reason_esc), o->reason);
    json_escape(path_esc, sizeof(path_esc), o->report_path);
    json_escape(name_esc, sizeof(name_esc), o->report_name);

    jput(body, &n,
        "{\"order_seq\":%ld,\"order_id\":\"o-%ld\",\"slot\":%d,\"mode\":\"%s\","
        "\"segments\":[",
        o->seq, o->seq, o->slot, o->mode_buggy ? "buggy" : "steady");
    for (int i = 0; i < o->nseg; i++)
        jput(body, &n, "%s%d", i ? "," : "", o->segments[i]);
    jput(body, &n, "],\"targets\":[");
    for (int i = 0; i < o->nseg; i++)
        jput(body, &n, "%s%d", i ? "," : "", o->targets[i]);
    jput(body, &n,
        "],\"hold_first\":%d,\"worker_pid\":%d,"
        "\"created_at_ms\":%ld,\"spawned_at_ms\":%ld,\"ended_at_ms\":%ld,"
        "\"status\":\"%s\",\"term_sig\":",
        o->hold_first, (int)o->worker_pid, o->created_at_ms,
        o->spawned_at_ms, o->ended_at_ms, order_status_name(o->status));
    if (o->term_sig) jput(body, &n, "%d", o->term_sig);
    else jput(body, &n, "null");
    jput(body, &n, ",\"term_sig_name\":");
    if (o->term_sig) jput(body, &n, "\"%s\"", signal_name_c(o->term_sig));
    else jput(body, &n, "null");
    jput(body, &n, ",\"exit_code\":");
    if (o->exit_code < 0) jput(body, &n, "null");
    else jput(body, &n, "%d", o->exit_code);
    jput(body, &n,
        ",\"last_temp\":%d,\"phase\":\"%s\",\"inspection\":\"%s\","
        "\"report_path\":",
        o->last_temp, o->phase[0] ? o->phase : "UNKNOWN",
        o->inspection ? "complete" : "incomplete");
    if (o->report_path[0]) jput(body, &n, "\"%s\"", path_esc);
    else jput(body, &n, "null");
    jput(body, &n, ",\"report_name\":");
    if (o->report_name[0]) jput(body, &n, "\"%s\"", name_esc);
    else jput(body, &n, "null");
    jput(body, &n, ",\"exit_reason\":\"%s\"}\n", reason_esc);
    atomic_write(o->file, body);
}

/* spawn 握手成功后建单：序号单调递增，与本次 fork 出的 pid 绑定 */
static struct order *order_create_locked(struct spawn_req *r, pid_t pid) {
    struct order *o = NULL;
    for (int i = 0; i < MAX_ORDERS; i++)
        if (!G.orders[i].used) { o = &G.orders[i]; break; }
    if (!o) {   /* 账本满：回收序号最小的旧工单（演示规模不会触发） */
        for (int i = 0; i < MAX_ORDERS; i++)
            if (!o || G.orders[i].seq < o->seq) o = &G.orders[i];
    }
    memset(o, 0, sizeof(*o));
    o->used = 1;
    o->seq = ++G.next_order_seq;
    o->slot = r->slot;
    o->mode_buggy = !strcmp(G.mode, "buggy");
    o->nseg = r->nseg;
    int acc = 25;                       /* 初温固定 25℃，与 worker 一致 */
    for (int i = 0; i < r->nseg && i < 8; i++) {
        o->segments[i] = r->segments[i];
        acc += r->segments[i];
        o->targets[i] = acc;
    }
    o->hold_first = r->hold_first;
    o->worker_pid = pid;
    long now = now_ms();
    o->created_at_ms = now;
    o->spawned_at_ms = now;
    o->status = ORD_RUNNING;
    o->exit_code = -1;
    o->last_temp = 25;
    snprintf(o->phase, sizeof(o->phase), "HEAT1");
    snprintf(o->file, sizeof(o->file), "%s/order-%06ld.json", G.order_dir, o->seq);
    order_build_reason_locked(o);
    order_persist_locked(o);
    return o;
}

static int order_parse_array(const char *j, const char *key, int *out, int maxn) {
    char pat[64];
    snprintf(pat, sizeof(pat), "\"%s\"", key);
    const char *p = strstr(j, pat);
    if (!p) return 0;
    p = strchr(p, '[');
    if (!p) return 0;
    p++;
    int n = 0;
    while (*p && *p != ']' && n < maxn) {
        while (*p && (*p < '0' || *p > '9') && *p != ']' && *p != '-') p++;
        if (*p == ']' || !*p) break;
        out[n++] = atoi(p);
        while (*p && ((*p >= '0' && *p <= '9') || *p == '-')) p++;
    }
    return n;
}

/* 启动时扫描 orders/ 回填账本（含上次控台留下的在途/终态工单） */
static void order_load_all(void) {
    DIR *d = opendir(G.order_dir);
    if (!d) return;
    struct dirent *de;
    while ((de = readdir(d))) {
        long seq;
        if (sscanf(de->d_name, "order-%ld.json", &seq) != 1) continue;
        char fp[PATH_LEN];
        snprintf(fp, sizeof(fp), "%s/%s", G.order_dir, de->d_name);
        char buf[8192];
        if (read_file_all(fp, buf, sizeof(buf)) < 0) continue;
        struct order *o = order_find_seq_locked(seq);
        if (!o) {
            for (int i = 0; i < MAX_ORDERS; i++)
                if (!G.orders[i].used) { o = &G.orders[i]; break; }
        }
        if (!o) continue;
        memset(o, 0, sizeof(*o));
        o->used = 1;
        o->seq = seq;
        o->slot = json_get_int(buf, "slot", 1);
        o->nseg = order_parse_array(buf, "segments", o->segments, 8);
        order_parse_array(buf, "targets", o->targets, 8);
        o->hold_first = json_get_int(buf, "hold_first", 1);
        o->worker_pid = (pid_t)json_get_int(buf, "worker_pid", -1);
        o->created_at_ms = json_get_long(buf, "created_at_ms", 0);
        o->spawned_at_ms = json_get_long(buf, "spawned_at_ms", 0);
        o->ended_at_ms = json_get_long(buf, "ended_at_ms", 0);
        o->term_sig = json_get_int(buf, "term_sig", 0);
        o->exit_code = json_get_int(buf, "exit_code", -1);
        o->last_temp = json_get_int(buf, "last_temp", 25);
        o->inspection = 0;
        char st[32] = {0}, insp[16] = {0};
        json_get_str(buf, "status", st, sizeof(st));
        json_get_str(buf, "inspection", insp, sizeof(insp));
        json_get_str(buf, "phase", o->phase, sizeof(o->phase));
        json_get_str(buf, "report_path", o->report_path, sizeof(o->report_path));
        json_get_str(buf, "report_name", o->report_name, sizeof(o->report_name));
        json_get_str(buf, "exit_reason", o->reason, sizeof(o->reason));
        if (!strcmp(st, "exited_signal")) o->status = ORD_EXITED_SIGNAL;
        else if (!strcmp(st, "exited_code")) o->status = ORD_EXITED_CODE;
        else if (!strcmp(st, "completed")) o->status = ORD_COMPLETED;
        else if (!strcmp(st, "exited_unknown")) o->status = ORD_UNKNOWN;
        else o->status = ORD_RUNNING;
        if (!strcmp(insp, "complete")) o->inspection = 1;
        snprintf(o->file, sizeof(o->file), "%s", fp);
        /* G.next_order_seq 记录“已分配的最大序号”，建单时前置 ++ 得到下一号 */
        if (seq > G.next_order_seq) G.next_order_seq = seq;
        if (!o->reason[0]) order_build_reason_locked(o);
    }
    closedir(d);
}

/* 用账本里每槽最新一笔重建内存槽位卡（重拉场景的权威来源） */
static void rebuild_slots_from_orders_locked(void) {
    for (int i = 0; i < MAX_ORDERS; i++) {
        struct order *o = &G.orders[i];
        if (!o->used) continue;
        int idx = o->slot % MAX_SLOTS;
        struct slot *s = &G.slots[idx];
        if (s->used && s->slot == o->slot && s->order_seq >= o->seq) continue;
        s->used = 1;
        s->slot = o->slot;
        s->order_seq = o->seq;
        s->worker_pid = o->worker_pid;
        s->alive = (o->status == ORD_RUNNING);
        s->term_sig = o->term_sig;
        s->exit_code = (o->status == ORD_EXITED_SIGNAL) ? 128 + o->term_sig
                                                        : o->exit_code;
        s->started_at = o->created_at_ms;
        snprintf(s->state_path, sizeof(s->state_path),
                 "%s/slot%d_state.json", G.data_dir, o->slot);
        snprintf(s->gate_path, sizeof(s->gate_path),
                 "%s/gate_slot%d", G.data_dir, o->slot);
    }
}

/* 从 worker 状态文件补“最后实测温度/相位/合格单”，但只接受与本单 pid 一致的文件，
 * 防止同槽下一笔的新状态文件（或旧文件残留）串到本单。 */
static void order_fill_measurement_locked(struct order *o) {
    char sp[PATH_LEN];
    snprintf(sp, sizeof(sp), "%s/slot%d_state.json", G.data_dir, o->slot);
    int fpid = worker_json_int(sp, "pid", -1);
    if (fpid != (int)o->worker_pid || o->worker_pid <= 0) return;
    int temp = worker_json_int(sp, "temp", o->last_temp);
    if (temp >= 0 && temp <= 1000) o->last_temp = temp;
    char ph[PHASE_LEN] = {0};
    if (json_file_str(sp, "phase", ph, sizeof(ph)) == 0 && ph[0])
        snprintf(o->phase, sizeof(o->phase), "%s", ph);
    char rep[PATH_LEN] = {0};
    if (json_file_str(sp, "report", rep, sizeof(rep)) == 0 && rep[0]) {
        snprintf(o->report_path, sizeof(o->report_path), "%s", rep);
        const char *base = strrchr(rep, '/');
        base = base ? base + 1 : rep;
        snprintf(o->report_name, sizeof(o->report_name), "%s", base);
    }
}

/* 对账单笔工单：合并 worker 自报状态与 /proc 存活，必要时落终态 */
static void order_reconcile_locked(struct order *o) {
    if (!o->used || o->worker_pid <= 0) return;
    char sp[PATH_LEN];
    snprintf(sp, sizeof(sp), "%s/slot%d_state.json", G.data_dir, o->slot);
    int fpid = worker_json_int(sp, "pid", -1);
    int same_file = (fpid == (int)o->worker_pid);
    int proc_alive = (kill(o->worker_pid, 0) == 0);

    if (same_file) order_fill_measurement_locked(o);

    if (o->status == ORD_RUNNING && same_file) {
        int walive = worker_json_int(sp, "alive", 1);
        int wsig = worker_json_int(sp, "term_sig", 0);
        int wecode = worker_json_int(sp, "exit_code", -1);
        if (!walive && wsig > 0) {
            /* worker 捕获信号后自己落了 ESTOP（SIGTERM/SIGINT/pdeath） */
            o->status = ORD_EXITED_SIGNAL;
            o->term_sig = wsig;
            o->exit_code = (wecode >= 0) ? wecode : 128 + wsig;
            o->ended_at_ms = now_ms();
            order_build_reason_locked(o);
            order_persist_locked(o);
            return;
        }
        if (!strcmp(o->phase, "DONE") && o->report_path[0]) {
            o->status = ORD_COMPLETED;
            o->inspection = 1;
            o->ended_at_ms = now_ms();
            order_build_reason_locked(o);
            order_persist_locked(o);
            return;
        }
    } else if (o->status == ORD_EXITED_CODE &&
               !strcmp(o->phase, "DONE") && o->report_path[0]) {
        o->status = ORD_COMPLETED;
        o->inspection = 1;
        order_build_reason_locked(o);
        order_persist_locked(o);
        return;
    }

    if (o->status == ORD_RUNNING && !proc_alive) {
        /* 进程已消失但 waitpid 与 worker 文件都没给原因（典型：控台先被强杀、
         * 子进程随后被 SIGKILL/未捕获信号带走；或重拉后装载的历史在途单）。
         * 收尸循环在同一拍先 drain waitpid，故走到这里的都不是本控台待收子进程，
         * 连续 2 拍确认后即判“原因未知”。 */
        o->missing_streak++;
        if (o->missing_streak >= 2) {
            o->status = ORD_UNKNOWN;
            o->ended_at_ms = now_ms();
            order_build_reason_locked(o);
            order_persist_locked(o);
        }
    } else if (proc_alive) {
        o->missing_streak = 0;
    }
}

static void reconcile_all_orders_locked(void) {
    for (int i = 0; i < MAX_ORDERS; i++)
        if (G.orders[i].used) order_reconcile_locked(&G.orders[i]);
}

static void persist_state_locked(void) {
    char body[STATE_BODY_SZ];
    size_t n = 0;
    if (G.supervisor_tid > 0)
        jput(body, &n,
            "{\"comm\":\"aging-console\",\"pid\":%d,\"ppid\":%d,\"mode\":\"%s\","
            "\"alive\":true,\"main_tid\":%d,\"supervisor_tid\":%d,"
            "\"thread_alive_count\":%d,\"thread_total_count\":%d,\"acceptors\":[",
            (int)getpid(), (int)getppid(), G.mode, (int)G.main_tid,
            (int)G.supervisor_tid, count_threads(), count_all_threads());
    else
        jput(body, &n,
            "{\"comm\":\"aging-console\",\"pid\":%d,\"ppid\":%d,\"mode\":\"%s\","
            "\"alive\":true,\"main_tid\":%d,\"supervisor_tid\":null,"
            "\"thread_alive_count\":%d,\"thread_total_count\":%d,\"acceptors\":[",
            (int)getpid(), (int)getppid(), G.mode, (int)G.main_tid,
            count_threads(), count_all_threads());

    int first = 1;
    for (int i = 0; i < MAX_ACCEPT; i++) {
        struct acceptor *a = &G.accepts[i];
        if (!a->tid) continue;
        int alive = tid_alive(a->tid);
        if (alive)
            jput(body, &n,
                "%s{\"tid\":%d,\"slot\":%d,\"alive\":true,\"created_at_ms\":%ld,"
                "\"exited_at_ms\":null}",
                first ? (first = 0, "") : ",", (int)a->tid, a->slot, a->created_at);
        else
            jput(body, &n,
                "%s{\"tid\":%d,\"slot\":%d,\"alive\":false,\"created_at_ms\":%ld,"
                "\"exited_at_ms\":%ld}",
                first ? (first = 0, "") : ",", (int)a->tid, a->slot,
                a->created_at, a->exited_at);
    }

    jput(body, &n, "],\"slots\":[");
    first = 1;
    for (int i = 0; i < MAX_SLOTS; i++) {
        struct slot *s = &G.slots[i];
        if (!s->used) continue;
        struct order *o = order_current_for_slot_locked(s->slot);
        jput(body, &n,
            "%s{\"slot\":%d,\"worker_pid\":%d,\"alive\":%s,\"exit_code\":",
            first ? (first = 0, "") : ",", s->slot, (int)s->worker_pid,
            s->alive ? "true" : "false");
        if (s->alive || s->exit_code < 0) jput(body, &n, "null");
        else jput(body, &n, "%d", s->exit_code);
        jput(body, &n, ",\"term_sig\":");
        if (s->alive || !s->term_sig) jput(body, &n, "null");
        else jput(body, &n, "%d", s->term_sig);
        jput(body, &n, ",\"state_path\":\"%s\",\"gate_path\":\"%s\"",
             s->state_path, s->gate_path);
        /* 卡片对账字段：本次派单号 / 最后实测温度 / 相位 / 终态原因 / 完检与合格单 */
        if (o) {
            char reason_esc[REASON_LEN * 2 + 8], rname_esc[160], ph_esc[40];
            json_escape(reason_esc, sizeof(reason_esc), o->reason);
            json_escape(rname_esc, sizeof(rname_esc), o->report_name);
            json_escape(ph_esc, sizeof(ph_esc), o->phase);
            jput(body, &n,
                ",\"order_seq\":%ld,\"order_id\":\"o-%ld\","
                "\"last_temp\":%d,\"phase\":\"%s\","
                "\"status\":\"%s\",\"inspection\":\"%s\","
                "\"exit_reason\":\"%s\",\"report_name\":",
                o->seq, o->seq, o->last_temp,
                o->phase[0] ? ph_esc : "UNKNOWN", order_status_name(o->status),
                o->inspection ? "complete" : "incomplete", reason_esc);
            if (o->report_name[0]) jput(body, &n, "\"%s\"", rname_esc);
            else jput(body, &n, "null");
            jput(body, &n, ",\"ended_at_ms\":%ld,\"created_at_ms\":%ld}",
                 o->ended_at_ms, o->created_at_ms);
        } else {
            jput(body, &n, ",\"order_seq\":%ld,\"order_id\":null,"
                 "\"last_temp\":null,\"phase\":null,\"status\":%s,"
                 "\"inspection\":\"incomplete\",\"exit_reason\":null,"
                 "\"report_name\":null,\"ended_at_ms\":null,\"created_at_ms\":null}",
                 s->order_seq, s->alive ? "\"running\"" : "\"exited_code\"");
        }
    }

    jput(body, &n, "],\"events\":[");
    int base = G.n_events > MAX_EVENTS ? G.n_events - MAX_EVENTS : 0;
    first = 1;
    for (int i = base; i < G.n_events; i++) {
        struct event *e = &G.events[i % MAX_EVENTS];
        char esc[300];
        json_escape(esc, sizeof(esc), e->text);
        jput(body, &n, "%s{\"at_ms\":%ld,\"text\":\"%s\"}",
            first ? (first = 0, "") : ",", e->ts, esc);
    }
    jput(body, &n, "],\"updated_at_ms\":%ld}\n", now_ms());
    atomic_write(G.state_path, body);
}

static void persist_state(void) {
    pthread_mutex_lock(&G.lock);
    persist_state_locked();
    pthread_mutex_unlock(&G.lock);
}

/* ---------------- 子进程拉起（含 pdeath 握手） ---------------- */

/* 必须由"希望被 pdeath 绑定"的线程调用：buggy=接单线程，steady=监督线程 */
static pid_t spawn_worker(struct spawn_req *r, char *err, size_t errsz) {
    int pipefd[2];
    if (pipe(pipefd) != 0) {
        snprintf(err, errsz, "pipe: %s", strerror(errno));
        return -1;
    }
    pid_t pid = fork();
    if (pid < 0) {
        snprintf(err, errsz, "fork: %s", strerror(errno));
        close(pipefd[0]); close(pipefd[1]);
        return -1;
    }
    if (pid == 0) {
        /*
         * 子进程：关闭所有无关 fd，只保留握手管道写端 pipefd[1] 与标准流 0/1/2。
         * 尤其必须关掉继承来的客户端连接 socket，否则 worker 持有它会让
         * 客户端 recv 永远等不到 EOF（连接看似未关闭）。
         */
        DIR *fdd = opendir("/proc/self/fd");
        if (fdd) {
            struct dirent *de;
            while ((de = readdir(fdd))) {
                if (de->d_name[0] == '.') continue;
                int x = atoi(de->d_name);
                if (x == pipefd[1] || x <= 2) continue;
                close(x);
            }
            closedir(fdd);
        }
        /* 子进程：装配 exec 参数 */
        char slot[24], init[24], state[PATH_LEN], gate[PATH_LEN],
             rdir[PATH_LEN], rfd[24], seg[128], hold[16];
        snprintf(slot, sizeof(slot), "%d", r->slot);
        snprintf(init, sizeof(init), "25");
        snprintf(state, sizeof(state), "%s/slot%d_state.json", G.data_dir, r->slot);
        snprintf(gate, sizeof(gate), "%s/gate_slot%d", G.data_dir, r->slot);
        snprintf(rdir, sizeof(rdir), "%s", G.report_dir);
        snprintf(rfd, sizeof(rfd), "%d", pipefd[1]);
        snprintf(hold, sizeof(hold), "%d", r->hold_first);
        seg[0] = 0;
        for (int i = 0; i < r->nseg; i++)
            snprintf(seg + strlen(seg), sizeof(seg) - strlen(seg),
                     "%s%d", i ? "," : "", r->segments[i]);
        execl(G.worker_bin, "slot-worker",
              "--slot", slot, "--init", init, "--segments", seg,
              "--state", state, "--gate", gate, "--reports", rdir,
              "--ready-fd", rfd, "--hold-first", hold, (char *)NULL);
        _exit(127);
    }
    close(pipefd[1]);  /* 父进程必须关闭写端，read 才会在握手字节后遇 EOF 返回 */
    char rb = 0;
    ssize_t rn = read(pipefd[0], &rb, 1);   /* 等子进程装好 PR_SET_PDEATHSIG */
    close(pipefd[0]);
    if (rn != 1) {
        int st; waitpid(pid, &st, 0);
        snprintf(err, errsz, "worker 握手失败（无法确认 pdeath 已安装）");
        return -1;
    }

    pthread_mutex_lock(&G.lock);
    struct slot *s = &G.slots[r->slot % MAX_SLOTS];
    s->used = 1; s->slot = r->slot;
    s->alive = 1; s->worker_pid = pid;
    s->exit_code = -1; s->term_sig = 0;
    snprintf(s->state_path, sizeof(s->state_path),
             "%s/slot%d_state.json", G.data_dir, r->slot);
    snprintf(s->gate_path, sizeof(s->gate_path),
             "%s/gate_slot%d", G.data_dir, r->slot);
    s->started_at = now_ms();
    /* 建本次派单工单并与 pid/代次绑定；槽位卡之后只认当前代次 */
    struct order *o = order_create_locked(r, pid);
    s->order_seq = o->seq;
    r->order_seq = o->seq;
    r->worker_pid = pid;
    pthread_mutex_unlock(&G.lock);
    return pid;
}

/* ---------------- 常驻监督线程（仅 steady 模式） ---------------- */

static void *supervisor_main(void *arg) {
    (void)arg;
    prctl(PR_SET_NAME, "slot-supervisor");
    pthread_mutex_lock(&G.lock);
    G.supervisor_tid = gettid();
    pthread_mutex_unlock(&G.lock);
    evf("槽位监督线程已常驻 tid=%d（pdeath 将绑定本线程）", (int)gettid());

    for (;;) {
        struct spawn_req *r = NULL;
        ssize_t rn = read(G.sup_qfd, &r, sizeof(r));
        if (rn <= 0) continue;
        char err[256] = {0};
        pid_t pid = spawn_worker(r, err, sizeof(err));
        pthread_mutex_lock(&r->lock);
        r->result_ok = pid > 0;
        if (pid > 0)
            snprintf(r->result_msg, sizeof(r->result_msg),
                     "worker pid=%d 由监督线程 %d 拉起", (int)pid, (int)gettid());
        else
            snprintf(r->result_msg, sizeof(r->result_msg), "%s", err);
        r->finished = 1;
        pthread_cond_signal(&r->spawned);
        pthread_mutex_unlock(&r->lock);
        req_unref(r);   /* 管道在途引用用完释放 */
    }
    return NULL;
}

/* ---------------- 接单线程（每次派单新建，派完即退） ---------------- */

static void *acceptor_main(void *p) {
    struct accept_arg *a = p;
    struct spawn_req *r = a->req;
    int is_buggy = a->is_buggy;
    free(a);  /* aa 只是个启动信封，真正的生命周期在 r 上 */
    prctl(PR_SET_NAME, "order-acceptor");
    pid_t tid = gettid();

    pthread_mutex_lock(&G.lock);
    for (int i = 0; i < MAX_ACCEPT; i++) {
        if (!G.accepts[i].tid) {
            G.accepts[i].tid = tid;
            G.accepts[i].slot = r->slot;
            G.accepts[i].alive = 1;
            G.accepts[i].created_at = now_ms();
            break;
        }
    }
    pthread_mutex_unlock(&G.lock);
    evf("接单线程 tid=%d 接获 %d 号槽派单（mode=%s）",
        (int)tid, r->slot, G.mode);

    if (is_buggy) {
        /* 故障模式：接单线程亲自 fork —— pdeath 绑定到短命线程 */
        char err[256] = {0};
        pid_t pid = spawn_worker(r, err, sizeof(err));
        pthread_mutex_lock(&r->lock);
        r->result_ok = pid > 0;
        if (pid > 0)
            snprintf(r->result_msg, sizeof(r->result_msg),
                     "worker pid=%d 由短命接单线程 %d 拉起", (int)pid, (int)tid);
        else
            snprintf(r->result_msg, sizeof(r->result_msg), "%s", err);
        r->finished = 1;
        pthread_cond_signal(&r->spawned);
        pthread_mutex_unlock(&r->lock);

        /*
         * 陪跑：真实接单线程派单后还要盯到首段到温、完成停检交接才退出。
         * 它一退出，绑定到它的 pdeath 信号即刻发出 —— 复现"首段到 40 后停机"。
         */
        if (pid > 0 && r->hold_first && r->nseg > 1) {
            char sp[PATH_LEN];
            snprintf(sp, sizeof(sp), "%s/slot%d_state.json", G.data_dir, r->slot);
            int first_target = 25 + r->segments[0];  /* 初温 25 + 首段温升 */
            for (int guard = 0; guard < 600; guard++) {   /* 最长陪跑 60s */
                struct timespec gts = { 0, 100 * 1000000L };
                nanosleep(&gts, NULL);
                int temp = worker_json_int(sp, "temp", -1);
                int alive = worker_json_int(sp, "alive", 0);
                if (!alive) break;
                if (worker_phase_is(sp, "HOLD") && temp >= first_target) break;
            }
            evf("接单线程 tid=%d 陪跑到首段到温 %d，准备退出（将触发 pdeath）",
                (int)tid, first_target);
        }
    } else {
        /* 稳态模式：转交常驻监督线程 fork，自己不碰 fork，也不等 spawn 结果 */
        int busy = 0;
        pthread_mutex_lock(&G.lock);
        for (int i = 0; i < MAX_SLOTS; i++)
            if (G.slots[i].used && G.slots[i].slot == r->slot && G.slots[i].alive)
                busy = 1;
        pthread_mutex_unlock(&G.lock);
        if (busy) {
            pthread_mutex_lock(&r->lock);
            r->result_ok = 0;
            snprintf(r->result_msg, sizeof(r->result_msg),
                     "%d 号槽已有在途子进程，拒绝重复派单", r->slot);
            r->finished = 1;
            pthread_cond_signal(&r->spawned);
            pthread_mutex_unlock(&r->lock);
        } else {
            req_ref(r);  /* 监督线程从管道取走期间持有的引用 */
            struct spawn_req *rptr = r;
            ssize_t wn = write(G.sup_wfd, &rptr, sizeof(rptr));
            (void)wn;
            /* 转交即走：监督线程 spawn 完会置 finished 并 signal 给 conn 线程 */
        }
    }

    /* 接单线程退出（buggy 模式此刻触发子进程 pdeath） */
    pthread_mutex_lock(&G.lock);
    for (int i = 0; i < MAX_ACCEPT; i++) {
        if (G.accepts[i].tid == tid) {
            G.accepts[i].alive = 0;
            G.accepts[i].exited_at = now_ms();
            break;
        }
    }
    evf_locked("接单线程 tid=%d 已退出（不留驻）", (int)tid);
    persist_state_locked();
    pthread_mutex_unlock(&G.lock);

    req_unref(r);   /* 释放 acceptor 自己那一份引用 */
    return NULL;
}

/* ---------------- 收尸线程：轮询 waitpid，记录退出信息 ---------------- */

/* 处理一个已回收子进程的退出回报（调用方持有 G.lock）。
 * 关键：回报只写入 pid 对应的那一笔工单；只有当槽位当前代次仍指向本单时，
 * 才刷新槽位卡，避免“同槽下一笔”被旧进程的退出回报覆盖。 */
static void reap_one_locked(pid_t pid, int sig, int code) {
    /* worker 捕获信号后会 _exit(128+sig)：waitpid 看到的是退出码而非信号终止，
     * 这里把 128+N 归一为信号 N，保证工单账本与槽位记录的退出原因一致。 */
    if (!sig && code > 128 && code < 128 + 64) sig = code - 128;
    long now = now_ms();
    struct order *o = order_find_by_pid_locked(pid);
    struct slot *s = NULL;
    for (int i = 0; i < MAX_SLOTS; i++) {
        if (G.slots[i].used && G.slots[i].worker_pid == pid) { s = &G.slots[i]; break; }
    }

    if (o) {
        if (sig) {
            o->status = ORD_EXITED_SIGNAL;
            o->term_sig = sig;
            o->exit_code = 128 + sig;
        } else {
            o->term_sig = 0;
            o->exit_code = code;
            o->status = ORD_EXITED_CODE;
        }
        o->ended_at_ms = now;
        o->missing_streak = 0;
        order_fill_measurement_locked(o);   /* 补最后实测温度/相位（SIGHUP 不写 ESTOP） */
        if (!sig && code == 0 && !strcmp(o->phase, "DONE") && o->report_path[0]) {
            o->status = ORD_COMPLETED;      /* worker 跑完出单后正常退出 */
            o->inspection = 1;
        }
        order_build_reason_locked(o);
        order_persist_locked(o);
    }

    if (s) {
        int is_current = (o == NULL) || (s->order_seq == o->seq);
        s->alive = 0;
        s->exit_code = code;
        s->term_sig = sig ? sig : (code > 128 ? code - 128 : 0);
        if (is_current && o) s->order_seq = o->seq;
        if (s->term_sig)
            evf_locked("%d 号槽子进程 pid=%d 退出，被信号 %d 终止"
                       "（工单 o-%ld，最后实测 %d℃）",
                s->slot, (int)pid, s->term_sig, o ? o->seq : 0,
                o ? o->last_temp : -1);
        else
            evf_locked("%d 号槽子进程 pid=%d 正常退出，exit=%d"
                       "（工单 o-%ld，最后实测 %d℃）",
                s->slot, (int)pid, code, o ? o->seq : 0, o ? o->last_temp : -1);
    } else if (o) {
        /* 该 pid 已不属于槽位当前代次（同槽已派下一笔）：只记旧工单，不动卡片 */
        evf_locked("%d 号槽旧工单 o-%ld 的子进程 pid=%d 退出（%s），"
                   "退出回报已隔离，不覆盖当前派单状态",
            o->slot, o->seq, (int)pid, order_status_name(o->status));
    } else {
        evf_locked("收尸：未登记子进程 pid=%d 退出 sig=%d code=%d",
                   (int)pid, sig, code);
    }
}

static void *reaper_main(void *arg) {
    (void)arg;
    prctl(PR_SET_NAME, "child-reaper");
    long last_cs_persist = 0;
    for (;;) {
        int reaped_any = 0;
        pthread_mutex_lock(&G.lock);
        /* 一次把当前所有已退出子进程收干净，避免每拍只收一个造成回报积压 */
        for (;;) {
            int status;
            pid_t pid = waitpid(-1, &status, WNOHANG);
            if (pid <= 0) break;
            int sig = WIFSIGNALED(status) ? WTERMSIG(status) : 0;
            int code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
            reap_one_locked(pid, sig, code);
            reaped_any = 1;
        }
        /* 对账：worker 自报 ESTOP/DONE、重拉后的历史单、控台先死导致的未知消失 */
        reconcile_all_orders_locked();
        long tnow = now_ms();
        if (reaped_any || tnow - last_cs_persist >= 500) {
            persist_state_locked();
            last_cs_persist = tnow;
        }
        pthread_mutex_unlock(&G.lock);
        struct timespec ts = { 0, 100 * 1000000L };
        nanosleep(&ts, NULL);
    }
    return NULL;
}

/* ---------------- 极简 JSON 取值（请求解析够用即可） ---------------- */

static int json_get_int(const char *j, const char *key, int dflt) {
    char pat[64]; snprintf(pat, sizeof(pat), "\"%s\"", key);
    const char *p = strstr(j, pat);
    if (!p) return dflt;
    p = strchr(p + strlen(pat), ':');
    if (!p) return dflt;
    p++;
    while (*p == ' ' || *p == '\t') p++;
    if (*p < '0' || *p > '9') return dflt;
    return atoi(p);
}

static long json_get_long(const char *j, const char *key, long dflt) {
    char pat[80]; snprintf(pat, sizeof(pat), "\"%s\"", key);
    const char *p = strstr(j, pat);
    if (!p) return dflt;
    p = strchr(p + strlen(pat), ':');
    if (!p) return dflt;
    p++;
    while (*p == ' ' || *p == '\t') p++;
    if (*p < '0' || *p > '9') return dflt;
    return strtol(p, NULL, 10);
}

/* 取 "segments":[15,10] 数组 */
static int json_get_segs(const char *j, int *out, int maxn) {
    const char *p = strstr(j, "\"segments\"");
    if (!p) return 0;
    p = strchr(p, '[');
    if (!p) return 0;
    int n = 0;
    p++;
    while (*p && *p != ']' && n < maxn) {
        while (*p && (*p < '0' || *p > '9') && *p != ']' && *p != '-') p++;
        if (*p == ']' || !*p) break;
        out[n++] = atoi(p);
        while (*p && ((*p >= '0' && *p <= '9') || *p == '-')) p++;
    }
    return n;
}

/* ---------------- 命令处理 ---------------- */

static void send_reply(int fd, const char *fmt, ...) {
    char body[LINE_MAX];
    va_list ap; va_start(ap, fmt);
    vsnprintf(body, sizeof(body), fmt, ap);
    va_end(ap);
    size_t len = strlen(body);
    if (body[len - 1] != '\n') { body[len++] = '\n'; body[len] = 0; }
    write(fd, body, len);
}

static void handle_line(const char *line, int fd) {
    int cmd_slot = json_get_int(line, "slot", 1);
    if (strstr(line, "\"dispatch\"")) {
        struct spawn_req *r = calloc(1, sizeof(*r));
        pthread_mutex_init(&r->lock, NULL);
        pthread_cond_init(&r->spawned, NULL);
        r->slot = cmd_slot;
        r->nseg = json_get_segs(line, r->segments, 8);
        r->hold_first = strstr(line, "\"hold_first\"") ?
                        json_get_int(line, "hold_first", 1) : 1;
        if (r->nseg <= 0) {
            send_reply(fd, "{\"ok\":false,\"error\":\"segments 缺失\"}");
            pthread_cond_destroy(&r->spawned);
            pthread_mutex_destroy(&r->lock);
            free(r);
            return;
        }
        r->refs = 1;  /* conn 线程持有第一份引用 */
        evf("收到 %d 号槽派单 segments=%d 段 hold_first=%d",
            r->slot, r->nseg, r->hold_first);

        struct accept_arg *aa = calloc(1, sizeof(*aa));
        aa->req = req_ref(r);   /* acceptor 持有第二份引用 */
        aa->is_buggy = !strcmp(G.mode, "buggy");

        pthread_t t;
        pthread_create(&t, NULL, acceptor_main, aa);
        pthread_detach(t);

        /* conn 是 spawned 条件的唯一等待者，只等 spawn 结果 */
        pthread_mutex_lock(&r->lock);
        while (!r->finished)
            pthread_cond_wait(&r->spawned, &r->lock);
        int ok = r->result_ok;
        char msg[256]; snprintf(msg, sizeof(msg), "%s", r->result_msg);
        int rslot = r->slot;
        pthread_mutex_unlock(&r->lock);

        send_reply(fd,
            "{\"ok\":%s,\"mode\":\"%s\",\"slot\":%d,"
            "\"order_seq\":%ld,\"order_id\":\"o-%ld\",\"worker_pid\":%d,"
            "\"message\":\"%s\"}",
            ok ? "true" : "false", G.mode, rslot,
            (long)r->order_seq, (long)r->order_seq, (int)r->worker_pid, msg);
        persist_state();
        req_unref(r);   /* conn 引用释放；acceptor（及可能的监督线程）仍安全 */
        return;
    }

    if (strstr(line, "\"release\"")) {
        char gate[PATH_LEN];
        snprintf(gate, sizeof(gate), "%s/gate_slot%d", G.data_dir, cmd_slot);
        int f = open(gate, O_WRONLY | O_CREAT, 0644);
        if (f >= 0) { close(f); }
        evf("控台放行 %d 号槽次段（gate 已置位）", cmd_slot);
        send_reply(fd, "{\"ok\":true,\"slot\":%d,\"released\":true}", cmd_slot);
        persist_state();
        return;
    }

    if (strstr(line, "\"status\"")) {
        pthread_mutex_lock(&G.lock);
        persist_state_locked();
        pthread_mutex_unlock(&G.lock);
        int sf = open(G.state_path, O_RDONLY);
        if (sf >= 0) {
            char buf[LINE_MAX];
            ssize_t rn = read(sf, buf, sizeof(buf) - 1);
            if (rn > 0) { buf[rn] = 0; write(fd, buf, rn); }
            close(sf);
        }
        return;
    }

    send_reply(fd, "{\"ok\":false,\"error\":\"unknown command\"}");
}

/* ---------------- main ---------------- */

static void usage(const char *p) {
    fprintf(stderr, "usage: %s --mode buggy|steady --data-dir DIR --worker PATH\n", p);
    exit(2);
}

/* 每个入站连接一个处理线程，保证并发派单互不阻塞 */
struct conn_arg { int fd; char *line; };

static void *conn_main(void *p) {
    struct conn_arg *ca = p;
    prctl(PR_SET_NAME, "conn-handler");
    handle_line(ca->line, ca->fd);
    close(ca->fd);
    free(ca->line);
    free(ca);
    return NULL;
}

int main(int argc, char **argv) {
    memset(&G, 0, sizeof(G));
    G.main_tid = gettid();
    pthread_mutex_init(&G.lock, NULL);

    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--mode") && i + 1 < argc)
            snprintf(G.mode, sizeof(G.mode), "%s", argv[++i]);
        else if (!strcmp(argv[i], "--data-dir") && i + 1 < argc)
            snprintf(G.data_dir, sizeof(G.data_dir), "%s", argv[++i]);
        else if (!strcmp(argv[i], "--worker") && i + 1 < argc)
            snprintf(G.worker_bin, sizeof(G.worker_bin), "%s", argv[++i]);
        else usage(argv[0]);
    }
    if (G.mode[0] == 0 || G.data_dir[0] == 0 || G.worker_bin[0] == 0)
        usage(argv[0]);

    prctl(PR_SET_NAME, "aging-console");
    snprintf(G.sock_path, sizeof(G.sock_path), "%s/console.sock", G.data_dir);
    snprintf(G.state_path, sizeof(G.state_path), "%s/console_state.json", G.data_dir);
    snprintf(G.report_dir, sizeof(G.report_dir), "%s/reports", G.data_dir);
    snprintf(G.order_dir, sizeof(G.order_dir), "%s/orders", G.data_dir);
    snprintf(G.event_log_path, sizeof(G.event_log_path), "%s/events.log", G.data_dir);
    mkdir(G.data_dir, 0755);
    mkdir(G.report_dir, 0755);
    mkdir(G.order_dir, 0755);
    unlink(G.sock_path);

    /* 工作线程启动前先回填持久化事件与工单账本，重拉后记录不丢、代次不乱 */
    load_events();
    order_load_all();
    pthread_mutex_lock(&G.lock);
    rebuild_slots_from_orders_locked();
    pthread_mutex_unlock(&G.lock);
    load_slot_history();   /* 旧版本数据目录（无 orders/）的 worker 文件兜底 */

    int sup_pipe[2];
    pipe(sup_pipe);
    G.sup_qfd = sup_pipe[0];       /* 读端：监督线程持有 */
    G.sup_wfd = sup_pipe[1];       /* 写端：接单线程投递 spawn 请求 */
    fcntl(sup_pipe[1], F_SETPIPE_SZ, 65536);

    pthread_t reaper;
    pthread_create(&reaper, NULL, reaper_main, NULL);
    pthread_detach(reaper);

    if (!strcmp(G.mode, "steady")) {
        pthread_t sup;
        pthread_create(&sup, NULL, supervisor_main, NULL);
        pthread_detach(sup);
        /* 等监督线程登记 tid */
        for (int i = 0; i < 50 && G.supervisor_tid <= 0; i++) {
            struct timespec ts = {0, 20 * 1000000L};
            nanosleep(&ts, NULL);
        }
    } else if (strcmp(G.mode, "buggy")) {
        fprintf(stderr, "未知 mode: %s\n", G.mode);
        return 2;
    }

    G.listen_fd = socket(AF_UNIX, SOCK_STREAM, 0);
    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    if (strlen(G.sock_path) >= sizeof(addr.sun_path)) {
        fprintf(stderr, "socket path too long: %s\n", G.sock_path);
        return 1;
    }
    snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", G.sock_path);
    if (bind(G.listen_fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        perror("bind"); return 1;
    }
    chmod(G.sock_path, 0666);
    listen(G.listen_fd, 16);

    evf("控台启动 pid=%d mode=%s worker=%s",
        (int)getpid(), G.mode, G.worker_bin);
    persist_state();

    for (;;) {
        int cfd = accept(G.listen_fd, NULL, NULL);
        if (cfd < 0) continue;
        char line[LINE_MAX];
        size_t used = 0;
        ssize_t rn;
        while (used < sizeof(line) - 1 &&
               (rn = read(cfd, line + used, sizeof(line) - 1 - used)) > 0) {
            used += (size_t)rn;
            line[used] = 0;
            if (strchr(line, '\n')) break;
        }
        if (used == 0) {
            send_reply(cfd, "{\"ok\":false,\"error\":\"empty request\"}");
            close(cfd);
            continue;
        }
        line[used] = 0;
        struct conn_arg *ca = calloc(1, sizeof(*ca));
        ca->fd = cfd;
        ca->line = strdup(line);
        pthread_t ct;
        if (pthread_create(&ct, NULL, conn_main, ca) == 0) {
            pthread_detach(ct);
        } else {
            send_reply(cfd, "{\"ok\":false,\"error\":\"spawn conn thread\"}");
            close(cfd);
            free(ca->line);
            free(ca);
        }
    }
}
