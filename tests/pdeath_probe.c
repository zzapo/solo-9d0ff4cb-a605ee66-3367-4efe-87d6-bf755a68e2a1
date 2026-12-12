/*
 * 探针：验证 PR_SET_PDEATHSIG 在多线程父进程中的作用域。
 * 子进程被"短命接单线程"fork 出来，随后该线程退出，主线程仍存活。
 * 若子进程在主线程仍活着时就收到信号，则证明 pdeath 信号绑定的是
 * "调用 fork 的那个线程"，而非整个父进程 —— 这就是本故障的根因。
 */
#define _GNU_SOURCE
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>

static volatile sig_atomic_t got_sig = 0;
static void on_term(int sig) { (void)sig; got_sig = 1; }

static void *short_lived_thread(void *arg) {
    pid_t *out = arg;
    pid_t pid = fork();
    if (pid == 0) {
        /* 子进程：安装处理器并请求"父退急停" */
        struct sigaction sa;
        memset(&sa, 0, sizeof(sa));
        sa.sa_handler = on_term;
        sigaction(SIGTERM, &sa, NULL);
        prctl(PR_SET_PDEATHSIG, SIGTERM);
        for (int i = 0; i < 100 && !got_sig; i++) usleep(100 * 1000);
        _exit(got_sig ? 42 : 0);
    }
    *out = pid;
    if (pid > 0) usleep(300 * 1000); /* 留时间让子进程先装好 pdeath 再退出本线程 */
    return NULL; /* 接单线程立即退出，主线程不动 */
}

int main(void) {
    pid_t child = -1;
    pthread_t t;
    pthread_create(&t, NULL, short_lived_thread, &child);
    pthread_join(t, NULL);
    printf("接单线程已退出，父主线程仍存活，child=%d，等待结果...\n", child);

    int status;
    pid_t r = waitpid(child, &status, 0);
    if (r < 0) { perror("waitpid"); return 2; }
    if (WIFSIGNALED(status)) {
        printf("结果: 子进程被信号 %d 杀死（线程级 pdeath 语义）\n", WTERMSIG(status));
        return 10;
    }
    if (WIFEXITED(status) && WEXITSTATUS(status) == 42) {
        printf("结果: 子进程收到 SIGTERM 后自行退出（线程级 pdeath 语义，被处理器捕获）\n");
        return 11;
    }
    printf("结果: 子进程在父主线程存活期间未收到信号（进程级语义），status=0x%x\n", status);
    return 0;
}
