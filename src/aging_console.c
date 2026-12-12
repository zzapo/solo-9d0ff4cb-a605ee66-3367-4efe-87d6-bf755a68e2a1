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
#define LINE_MAX     65536

#define gettid() ((pid_t)syscall(SYS_gettid))

struct slot {
    int  used;
    int  slot;
    int  alive;
    pid_t worker_pid;
    int  exit_code;
    int  term_sig;
    char state_path[PATH_LEN];
    char gate_path[PATH_LEN];
    long started_at;
};

struct acceptor {
    pid_t tid;
    int   slot;
    int   alive;
    long  created_at;
    long  exited_at;
};

struct event { long ts; char text[256]; };

struct spawn_req {
    int  slot;
    int  nseg;
    int  segments[8];
    int  hold_first;
    int  result_ok;
    char result_msg[256];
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

    pthread_mutex_t lock;
    struct slot slots[MAX_SLOTS];
    struct acceptor accepts[MAX_ACCEPT];
    struct event events[MAX_EVENTS];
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

static void evf_emit_locked(const char *fmt, va_list ap) {
    struct event *e = &G.events[G.n_events % MAX_EVENTS];
    e->ts = now_ms();
    vsnprintf(e->text, sizeof(e->text), fmt, ap);
    G.n_events++;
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
        jput(body, &n,
            "%s{\"slot\":%d,\"worker_pid\":%d,\"alive\":%s,\"exit_code\":",
            first ? (first = 0, "") : ",", s->slot, (int)s->worker_pid,
            s->alive ? "true" : "false");
        if (s->alive || s->exit_code < 0) jput(body, &n, "null");
        else jput(body, &n, "%d", s->exit_code);
        jput(body, &n, ",\"term_sig\":");
        if (s->alive || !s->term_sig) jput(body, &n, "null");
        else jput(body, &n, "%d", s->term_sig);
        jput(body, &n, ",\"state_path\":\"%s\",\"gate_path\":\"%s\"}",
             s->state_path, s->gate_path);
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

static void *reaper_main(void *arg) {
    (void)arg;
    prctl(PR_SET_NAME, "child-reaper");
    for (;;) {
        int status;
        pid_t pid = waitpid(-1, &status, WNOHANG);
        if (pid > 0) {
            int sig = WIFSIGNALED(status) ? WTERMSIG(status) : 0;
            int code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
            pthread_mutex_lock(&G.lock);
            for (int i = 0; i < MAX_SLOTS; i++) {
                struct slot *s = &G.slots[i];
                if (s->used && s->worker_pid == pid) {
                    s->alive = 0;
                    s->exit_code = code;
                    s->term_sig = sig ? sig : (code > 128 ? code - 128 : 0);
                if (s->term_sig)
                    evf_locked("%d 号槽子进程 pid=%d 退出，被信号 %d 终止",
                        s->slot, (int)pid, s->term_sig);
                else
                    evf_locked("%d 号槽子进程 pid=%d 正常退出，exit=%d",
                        s->slot, (int)pid, s->exit_code);
                break;
                }
            }
            persist_state_locked();
            pthread_mutex_unlock(&G.lock);
            continue;
        }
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
            "{\"ok\":%s,\"mode\":\"%s\",\"slot\":%d,\"message\":\"%s\"}",
            ok ? "true" : "false", G.mode, rslot, msg);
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
    mkdir(G.data_dir, 0755);
    mkdir(G.report_dir, 0755);
    unlink(G.sock_path);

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
    load_slot_history();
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
