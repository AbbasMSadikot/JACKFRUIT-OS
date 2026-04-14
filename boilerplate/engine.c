/*
 * engine.c - Supervised Multi-Container Runtime (User Space)
 *
 * Intentionally partial starter:
 *   - command-line shape is defined
 *   - key runtime data structures are defined
 *   - bounded-buffer skeleton is defined
 *   - supervisor / client split is outlined
 *
 * Students are expected to design:
 *   - the control-plane IPC implementation
 *   - container lifecycle and metadata synchronization
 *   - clone + namespace setup for each container
 *   - producer/consumer behavior for log buffering
 *   - signal handling and graceful shutdown
 */

#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <sys/mount.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#include <sys/resource.h>

#include "monitor_ioctl.h"

#define STACK_SIZE (1024 * 1024)
#define CONTAINER_ID_LEN 32
#define CONTROL_PATH "/tmp/mini_runtime.sock"
#define LOG_DIR "logs"
#define CONTROL_MESSAGE_LEN 4096
#define CHILD_COMMAND_LEN 256
#define LOG_CHUNK_SIZE 4096
#define LOG_BUFFER_CAPACITY 16
#define DEFAULT_SOFT_LIMIT (40UL << 20)
#define DEFAULT_HARD_LIMIT (64UL << 20)

typedef enum {
    CMD_SUPERVISOR = 0,
    CMD_START,
    CMD_RUN,
    CMD_PS,
    CMD_LOGS,
    CMD_STOP
} command_kind_t;

typedef enum {
    CONTAINER_STARTING = 0,
    CONTAINER_RUNNING,
    CONTAINER_STOPPED,
    CONTAINER_KILLED,
    CONTAINER_EXITED
} container_state_t;

typedef struct container_record {
    char id[CONTAINER_ID_LEN];
    char rootfs[PATH_MAX];
    pid_t host_pid;
    time_t started_at;
    container_state_t state;
    unsigned long soft_limit_bytes;
    unsigned long hard_limit_bytes;
    int exit_code;
    int exit_signal;
    int stop_requested;
    char log_path[PATH_MAX];
    int run_wait;
    int log_pipe_read_fd;
    int producer_joinable;
    pthread_t producer_thread;
    struct container_record *next;
} container_record_t;

typedef struct {
    char container_id[CONTAINER_ID_LEN];
    size_t length;
    char data[LOG_CHUNK_SIZE];
} log_item_t;

typedef struct {
    log_item_t items[LOG_BUFFER_CAPACITY];
    size_t head;
    size_t tail;
    size_t count;
    int shutting_down;
    pthread_mutex_t mutex;
    pthread_cond_t not_empty;
    pthread_cond_t not_full;
} bounded_buffer_t;

typedef struct {
    command_kind_t kind;
    char container_id[CONTAINER_ID_LEN];
    char rootfs[PATH_MAX];
    char command[CHILD_COMMAND_LEN];
    unsigned long soft_limit_bytes;
    unsigned long hard_limit_bytes;
    int nice_value;
} control_request_t;

typedef struct {
    int status;
    char message[CONTROL_MESSAGE_LEN];
} control_response_t;

typedef struct {
    char id[CONTAINER_ID_LEN];
    char rootfs[PATH_MAX];
    char command[CHILD_COMMAND_LEN];
    int nice_value;
    int log_write_fd;
} child_config_t;

typedef struct supervisor_ctx supervisor_ctx_t;

typedef struct {
    supervisor_ctx_t *ctx;
    int read_fd;
    char container_id[CONTAINER_ID_LEN];
} producer_args_t;

struct supervisor_ctx {
    int server_fd;
    int monitor_fd;
    int should_stop;
    pthread_t logger_thread;
    bounded_buffer_t log_buffer;
    pthread_mutex_t metadata_lock;
    container_record_t *containers;
};

static volatile sig_atomic_t g_supervisor_stop = 0;
static volatile sig_atomic_t g_supervisor_reap = 0;

static void usage(const char *prog)
{
    fprintf(stderr,
            "Usage:\n"
            "  %s supervisor <base-rootfs>\n"
            "  %s start <id> <container-rootfs> <command> [--soft-mib N] [--hard-mib N] [--nice N]\n"
            "  %s run <id> <container-rootfs> <command> [--soft-mib N] [--hard-mib N] [--nice N]\n"
            "  %s ps\n"
            "  %s logs <id>\n"
            "  %s stop <id>\n",
            prog, prog, prog, prog, prog, prog);
}

static int parse_mib_flag(const char *flag,
                          const char *value,
                          unsigned long *target_bytes)
{
    char *end = NULL;
    unsigned long mib;

    errno = 0;
    mib = strtoul(value, &end, 10);
    if (errno != 0 || end == value || *end != '\0') {
        fprintf(stderr, "Invalid value for %s: %s\n", flag, value);
        return -1;
    }

    if (mib > ULONG_MAX / (1UL << 20)) {
        fprintf(stderr, "Value for %s is too large: %s\n", flag, value);
        return -1;
    }

    *target_bytes = mib * (1UL << 20);
    return 0;
}

static int parse_optional_flags(control_request_t *req,
                                int argc,
                                char *argv[],
                                int start_index)
{
    int i;

    for (i = start_index; i < argc; i += 2) {
        char *end = NULL;
        long nice_value;

        if (i + 1 >= argc) {
            fprintf(stderr, "Missing value for option: %s\n", argv[i]);
            return -1;
        }

        if (strcmp(argv[i], "--soft-mib") == 0) {
            if (parse_mib_flag("--soft-mib", argv[i + 1], &req->soft_limit_bytes) != 0)
                return -1;
            continue;
        }

        if (strcmp(argv[i], "--hard-mib") == 0) {
            if (parse_mib_flag("--hard-mib", argv[i + 1], &req->hard_limit_bytes) != 0)
                return -1;
            continue;
        }

        if (strcmp(argv[i], "--nice") == 0) {
            errno = 0;
            nice_value = strtol(argv[i + 1], &end, 10);
            if (errno != 0 || end == argv[i + 1] || *end != '\0' ||
                nice_value < -20 || nice_value > 19) {
                fprintf(stderr,
                        "Invalid value for --nice (expected -20..19): %s\n",
                        argv[i + 1]);
                return -1;
            }
            req->nice_value = (int)nice_value;
            continue;
        }

        fprintf(stderr, "Unknown option: %s\n", argv[i]);
        return -1;
    }

    if (req->soft_limit_bytes > req->hard_limit_bytes) {
        fprintf(stderr, "Invalid limits: soft limit cannot exceed hard limit\n");
        return -1;
    }

    return 0;
}

static const char *state_to_string(container_state_t state)
{
    switch (state) {
    case CONTAINER_STARTING:
        return "starting";
    case CONTAINER_RUNNING:
        return "running";
    case CONTAINER_STOPPED:
        return "stopped";
    case CONTAINER_KILLED:
        return "killed";
    case CONTAINER_EXITED:
        return "exited";
    default:
        return "unknown";
    }
}

static void supervisor_signal_handler(int sig)
{
    if (sig == SIGCHLD) {
        g_supervisor_reap = 1;
        return;
    }
    g_supervisor_stop = 1;
}

static int send_all(int fd, const void *buf, size_t len)
{
    const char *p = (const char *)buf;
    size_t written = 0;

    while (written < len) {
        ssize_t n = send(fd, p + written, len - written, 0);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0)
            return -1;
        written += (size_t)n;
    }
    return 0;
}

static int recv_all(int fd, void *buf, size_t len)
{
    char *p = (char *)buf;
    size_t read_total = 0;

    while (read_total < len) {
        ssize_t n = recv(fd, p + read_total, len - read_total, 0);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0)
            return -1;
        read_total += (size_t)n;
    }
    return 0;
}

static container_record_t *find_container_by_id(supervisor_ctx_t *ctx, const char *id)
{
    container_record_t *cur = ctx->containers;
    while (cur) {
        if (strncmp(cur->id, id, sizeof(cur->id)) == 0)
            return cur;
        cur = cur->next;
    }
    return NULL;
}

static container_record_t *find_container_by_pid(supervisor_ctx_t *ctx, pid_t pid)
{
    container_record_t *cur = ctx->containers;
    while (cur) {
        if (cur->host_pid == pid)
            return cur;
        cur = cur->next;
    }
    return NULL;
}

static int running_or_starting(container_state_t state)
{
    return state == CONTAINER_STARTING || state == CONTAINER_RUNNING;
}

static int create_log_dir(void)
{
    if (mkdir(LOG_DIR, 0755) == 0 || errno == EEXIST)
        return 0;
    return -1;
}

static int bounded_buffer_init(bounded_buffer_t *buffer)
{
    int rc;

    memset(buffer, 0, sizeof(*buffer));

    rc = pthread_mutex_init(&buffer->mutex, NULL);
    if (rc != 0)
        return rc;

    rc = pthread_cond_init(&buffer->not_empty, NULL);
    if (rc != 0) {
        pthread_mutex_destroy(&buffer->mutex);
        return rc;
    }

    rc = pthread_cond_init(&buffer->not_full, NULL);
    if (rc != 0) {
        pthread_cond_destroy(&buffer->not_empty);
        pthread_mutex_destroy(&buffer->mutex);
        return rc;
    }

    return 0;
}

static void bounded_buffer_destroy(bounded_buffer_t *buffer)
{
    pthread_cond_destroy(&buffer->not_full);
    pthread_cond_destroy(&buffer->not_empty);
    pthread_mutex_destroy(&buffer->mutex);
}

static void bounded_buffer_begin_shutdown(bounded_buffer_t *buffer)
{
    pthread_mutex_lock(&buffer->mutex);
    buffer->shutting_down = 1;
    pthread_cond_broadcast(&buffer->not_empty);
    pthread_cond_broadcast(&buffer->not_full);
    pthread_mutex_unlock(&buffer->mutex);
}

/*
 * TODO:
 * Implement producer-side insertion into the bounded buffer.
 *
 * Requirements:
 *   - block or fail according to your chosen policy when the buffer is full
 *   - wake consumers correctly
 *   - stop cleanly if shutdown begins
 */
int bounded_buffer_push(bounded_buffer_t *buffer, const log_item_t *item)
{
    pthread_mutex_lock(&buffer->mutex);
    while (!buffer->shutting_down && buffer->count == LOG_BUFFER_CAPACITY)
        pthread_cond_wait(&buffer->not_full, &buffer->mutex);

    if (buffer->shutting_down) {
        pthread_mutex_unlock(&buffer->mutex);
        return -1;
    }

    buffer->items[buffer->tail] = *item;
    buffer->tail = (buffer->tail + 1) % LOG_BUFFER_CAPACITY;
    buffer->count++;
    pthread_cond_signal(&buffer->not_empty);
    pthread_mutex_unlock(&buffer->mutex);
    return 0;
}

/*
 * TODO:
 * Implement consumer-side removal from the bounded buffer.
 *
 * Requirements:
 *   - wait correctly while the buffer is empty
 *   - return a useful status when shutdown is in progress
 *   - avoid races with producers and shutdown
 */
int bounded_buffer_pop(bounded_buffer_t *buffer, log_item_t *item)
{
    pthread_mutex_lock(&buffer->mutex);
    while (buffer->count == 0 && !buffer->shutting_down)
        pthread_cond_wait(&buffer->not_empty, &buffer->mutex);

    if (buffer->count == 0 && buffer->shutting_down) {
        pthread_mutex_unlock(&buffer->mutex);
        return -1;
    }

    *item = buffer->items[buffer->head];
    buffer->head = (buffer->head + 1) % LOG_BUFFER_CAPACITY;
    buffer->count--;
    pthread_cond_signal(&buffer->not_full);
    pthread_mutex_unlock(&buffer->mutex);
    return 0;
}

/*
 * TODO:
 * Implement the logging consumer thread.
 *
 * Suggested responsibilities:
 *   - remove log chunks from the bounded buffer
 *   - route each chunk to the correct per-container log file
 *   - exit cleanly when shutdown begins and pending work is drained
 */
void *logging_thread(void *arg)
{
    supervisor_ctx_t *ctx = (supervisor_ctx_t *)arg;
    log_item_t item;

    while (bounded_buffer_pop(&ctx->log_buffer, &item) == 0) {
        char path[PATH_MAX];
        int fd;
        ssize_t wr = 0;

        snprintf(path, sizeof(path), "%s/%s.log", LOG_DIR, item.container_id);
        fd = open(path, O_CREAT | O_WRONLY | O_APPEND, 0644);
        if (fd < 0)
            continue;

        while ((size_t)wr < item.length) {
            ssize_t n = write(fd, item.data + wr, item.length - (size_t)wr);
            if (n < 0) {
                if (errno == EINTR)
                    continue;
                break;
            }
            wr += n;
        }
        close(fd);
    }

    return NULL;
}

static void *log_producer_thread(void *arg)
{
    producer_args_t *pa = (producer_args_t *)arg;
    char buf[LOG_CHUNK_SIZE];
    ssize_t n;

    for (;;) {
        log_item_t item;
        n = read(pa->read_fd, buf, sizeof(buf));
        if (n < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        if (n == 0)
            break;
        memset(&item, 0, sizeof(item));
        strncpy(item.container_id, pa->container_id, sizeof(item.container_id) - 1);
        item.length = (size_t)n;
        memcpy(item.data, buf, (size_t)n);
        if (bounded_buffer_push(&pa->ctx->log_buffer, &item) != 0)
            break;
    }

    close(pa->read_fd);
    free(pa);
    return NULL;
}

/*
 * TODO:
 * Implement the clone child entrypoint.
 *
 * Required outcomes:
 *   - isolated PID / UTS / mount context
 *   - chroot or pivot_root into rootfs
 *   - working /proc inside container
 *   - stdout / stderr redirected to the supervisor logging path
 *   - configured command executed inside the container
 */
int child_fn(void *arg)
{
    child_config_t *cfg = (child_config_t *)arg;

    if (setpriority(PRIO_PROCESS, 0, cfg->nice_value) != 0)
        perror("setpriority");

    if (sethostname(cfg->id, strlen(cfg->id)) != 0)
        perror("sethostname");

    if (chdir(cfg->rootfs) != 0) {
        perror("chdir rootfs");
        return 1;
    }
    if (chroot(".") != 0) {
        perror("chroot");
        return 1;
    }
    if (chdir("/") != 0) {
        perror("chdir /");
        return 1;
    }

    mkdir("/proc", 0555);
    if (mount("proc", "/proc", "proc", 0, NULL) != 0)
        perror("mount /proc");

    if (dup2(cfg->log_write_fd, STDOUT_FILENO) < 0 ||
        dup2(cfg->log_write_fd, STDERR_FILENO) < 0) {
        perror("dup2 log fd");
        return 1;
    }
    close(cfg->log_write_fd);

    execl("/bin/sh", "sh", "-c", cfg->command, (char *)NULL);
    perror("execl");
    return 1;
}

int register_with_monitor(int monitor_fd,
                          const char *container_id,
                          pid_t host_pid,
                          unsigned long soft_limit_bytes,
                          unsigned long hard_limit_bytes)
{
    struct monitor_request req;

    memset(&req, 0, sizeof(req));
    req.pid = host_pid;
    req.soft_limit_bytes = soft_limit_bytes;
    req.hard_limit_bytes = hard_limit_bytes;
    strncpy(req.container_id, container_id, sizeof(req.container_id) - 1);

    if (ioctl(monitor_fd, MONITOR_REGISTER, &req) < 0)
        return -1;

    return 0;
}

int unregister_from_monitor(int monitor_fd, const char *container_id, pid_t host_pid)
{
    struct monitor_request req;

    memset(&req, 0, sizeof(req));
    req.pid = host_pid;
    strncpy(req.container_id, container_id, sizeof(req.container_id) - 1);

    if (ioctl(monitor_fd, MONITOR_UNREGISTER, &req) < 0)
        return -1;

    return 0;
}

/*
 * TODO:
 * Implement the long-running supervisor process.
 *
 * Suggested responsibilities:
 *   - create and bind the control-plane IPC endpoint
 *   - initialize shared metadata and the bounded buffer
 *   - start the logging thread
 *   - accept control requests and update container state
 *   - reap children and respond to signals
 */
static int run_supervisor(const char *rootfs)
{
    supervisor_ctx_t ctx;
    int rc;
    int logger_started = 0;
    struct sigaction sa;

    memset(&ctx, 0, sizeof(ctx));
    ctx.server_fd = -1;
    ctx.monitor_fd = -1;
    (void)rootfs;

    rc = pthread_mutex_init(&ctx.metadata_lock, NULL);
    if (rc != 0) {
        errno = rc;
        perror("pthread_mutex_init");
        return 1;
    }

    rc = bounded_buffer_init(&ctx.log_buffer);
    if (rc != 0) {
        errno = rc;
        perror("bounded_buffer_init");
        pthread_mutex_destroy(&ctx.metadata_lock);
        return 1;
    }

    ctx.monitor_fd = open("/dev/container_monitor", O_RDWR);
    if (ctx.monitor_fd < 0)
        perror("open /dev/container_monitor");

    if (create_log_dir() != 0)
        perror("mkdir logs");

    ctx.server_fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (ctx.server_fd < 0) {
        perror("socket");
        goto cleanup;
    }

    unlink(CONTROL_PATH);
    {
        struct sockaddr_un addr;
        memset(&addr, 0, sizeof(addr));
        addr.sun_family = AF_UNIX;
        strncpy(addr.sun_path, CONTROL_PATH, sizeof(addr.sun_path) - 1);
        if (bind(ctx.server_fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
            perror("bind control socket");
            goto cleanup;
        }
    }

    if (listen(ctx.server_fd, 16) != 0) {
        perror("listen");
        goto cleanup;
    }

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = supervisor_signal_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGCHLD, &sa, NULL);

    rc = pthread_create(&ctx.logger_thread, NULL, logging_thread, &ctx);
    if (rc != 0) {
        errno = rc;
        perror("pthread_create logger");
        goto cleanup;
    }
    logger_started = 1;

    while (!g_supervisor_stop) {
        int client_fd;
        control_request_t req;
        control_response_t resp;
        container_record_t *cur;
        container_record_t *run_target = NULL;

        if (g_supervisor_reap) {
            int status;
            pid_t pid;
            g_supervisor_reap = 0;
            while ((pid = waitpid(-1, &status, WNOHANG)) > 0) {
                pthread_mutex_lock(&ctx.metadata_lock);
                cur = find_container_by_pid(&ctx, pid);
                if (cur) {
                    if (WIFEXITED(status)) {
                        cur->exit_code = WEXITSTATUS(status);
                        cur->exit_signal = 0;
                        cur->state = CONTAINER_EXITED;
                    } else if (WIFSIGNALED(status)) {
                        cur->exit_signal = WTERMSIG(status);
                        cur->exit_code = 128 + cur->exit_signal;
                        if (cur->stop_requested)
                            cur->state = CONTAINER_STOPPED;
                        else if (cur->exit_signal == SIGKILL)
                            cur->state = CONTAINER_KILLED;
                        else
                            cur->state = CONTAINER_STOPPED;
                    }
                    if (ctx.monitor_fd >= 0)
                        unregister_from_monitor(ctx.monitor_fd, cur->id, cur->host_pid);
                }
                pthread_mutex_unlock(&ctx.metadata_lock);
            }
        }

        client_fd = accept(ctx.server_fd, NULL, NULL);
        if (client_fd < 0) {
            if (errno == EINTR)
                continue;
            perror("accept");
            break;
        }

        memset(&req, 0, sizeof(req));
        memset(&resp, 0, sizeof(resp));
        if (recv_all(client_fd, &req, sizeof(req)) != 0) {
            close(client_fd);
            continue;
        }

        if (req.kind == CMD_START || req.kind == CMD_RUN) {
            child_config_t *cfg;
            container_record_t *rec;
            producer_args_t *pa;
            void *stack;
            int log_pipe[2];
            int flags = CLONE_NEWUTS | CLONE_NEWPID | CLONE_NEWNS | SIGCHLD;
            pid_t pid;

            pthread_mutex_lock(&ctx.metadata_lock);
            cur = find_container_by_id(&ctx, req.container_id);
            if (cur && running_or_starting(cur->state)) {
                pthread_mutex_unlock(&ctx.metadata_lock);
                resp.status = 1;
                snprintf(resp.message, sizeof(resp.message), "container id already running: %s", req.container_id);
                send_all(client_fd, &resp, sizeof(resp));
                close(client_fd);
                continue;
            }
            for (cur = ctx.containers; cur; cur = cur->next) {
                if (running_or_starting(cur->state) &&
                    strncmp(cur->rootfs, req.rootfs, sizeof(cur->rootfs)) == 0) {
                    pthread_mutex_unlock(&ctx.metadata_lock);
                    resp.status = 1;
                    snprintf(resp.message, sizeof(resp.message), "rootfs already in use: %s", req.rootfs);
                    send_all(client_fd, &resp, sizeof(resp));
                    close(client_fd);
                    goto next_loop;
                }
            }
            pthread_mutex_unlock(&ctx.metadata_lock);

            if (pipe(log_pipe) != 0) {
                resp.status = 1;
                snprintf(resp.message, sizeof(resp.message), "pipe failed: %s", strerror(errno));
                send_all(client_fd, &resp, sizeof(resp));
                close(client_fd);
                continue;
            }

            cfg = calloc(1, sizeof(*cfg));
            stack = malloc(STACK_SIZE);
            if (!cfg || !stack) {
                free(cfg);
                free(stack);
                close(log_pipe[0]);
                close(log_pipe[1]);
                resp.status = 1;
                snprintf(resp.message, sizeof(resp.message), "memory allocation failed");
                send_all(client_fd, &resp, sizeof(resp));
                close(client_fd);
                continue;
            }

            strncpy(cfg->id, req.container_id, sizeof(cfg->id) - 1);
            strncpy(cfg->rootfs, req.rootfs, sizeof(cfg->rootfs) - 1);
            strncpy(cfg->command, req.command, sizeof(cfg->command) - 1);
            cfg->nice_value = req.nice_value;
            cfg->log_write_fd = log_pipe[1];

            pid = clone(child_fn, (char *)stack + STACK_SIZE, flags, cfg);
            if (pid < 0) {
                resp.status = 1;
                snprintf(resp.message, sizeof(resp.message), "clone failed: %s", strerror(errno));
                close(log_pipe[0]);
                close(log_pipe[1]);
                free(cfg);
                free(stack);
                send_all(client_fd, &resp, sizeof(resp));
                close(client_fd);
                continue;
            }

            close(log_pipe[1]);
            free(cfg);
            free(stack);

            pa = calloc(1, sizeof(*pa));
            rec = calloc(1, sizeof(*rec));
            if (!pa || !rec) {
                free(pa);
                free(rec);
                kill(pid, SIGKILL);
                close(log_pipe[0]);
                resp.status = 1;
                snprintf(resp.message, sizeof(resp.message), "metadata allocation failed");
                send_all(client_fd, &resp, sizeof(resp));
                close(client_fd);
                continue;
            }

            pa->ctx = &ctx;
            pa->read_fd = log_pipe[0];
            strncpy(pa->container_id, req.container_id, sizeof(pa->container_id) - 1);
            if (pthread_create(&rec->producer_thread, NULL, log_producer_thread, pa) != 0) {
                free(pa);
                free(rec);
                kill(pid, SIGKILL);
                close(log_pipe[0]);
                resp.status = 1;
                snprintf(resp.message, sizeof(resp.message), "failed to create log producer");
                send_all(client_fd, &resp, sizeof(resp));
                close(client_fd);
                continue;
            }

            rec->producer_joinable = 1;
            rec->log_pipe_read_fd = log_pipe[0];
            rec->host_pid = pid;
            rec->started_at = time(NULL);
            rec->state = CONTAINER_RUNNING;
            rec->soft_limit_bytes = req.soft_limit_bytes;
            rec->hard_limit_bytes = req.hard_limit_bytes;
            rec->run_wait = (req.kind == CMD_RUN);
            strncpy(rec->id, req.container_id, sizeof(rec->id) - 1);
            strncpy(rec->rootfs, req.rootfs, sizeof(rec->rootfs) - 1);
            snprintf(rec->log_path, sizeof(rec->log_path), "%s/%s.log", LOG_DIR, rec->id);

            pthread_mutex_lock(&ctx.metadata_lock);
            rec->next = ctx.containers;
            ctx.containers = rec;
            pthread_mutex_unlock(&ctx.metadata_lock);

            if (ctx.monitor_fd >= 0 &&
                register_with_monitor(ctx.monitor_fd, rec->id, rec->host_pid,
                                      rec->soft_limit_bytes, rec->hard_limit_bytes) != 0) {
                perror("register_with_monitor");
            }

            if (req.kind == CMD_RUN) {
                int status;
                waitpid(pid, &status, 0);
                pthread_mutex_lock(&ctx.metadata_lock);
                run_target = find_container_by_id(&ctx, req.container_id);
                if (run_target) {
                    if (WIFEXITED(status)) {
                        run_target->exit_code = WEXITSTATUS(status);
                        run_target->exit_signal = 0;
                        run_target->state = CONTAINER_EXITED;
                    } else if (WIFSIGNALED(status)) {
                        run_target->exit_signal = WTERMSIG(status);
                        run_target->exit_code = 128 + run_target->exit_signal;
                        if (run_target->stop_requested)
                            run_target->state = CONTAINER_STOPPED;
                        else if (run_target->exit_signal == SIGKILL)
                            run_target->state = CONTAINER_KILLED;
                        else
                            run_target->state = CONTAINER_STOPPED;
                    }
                    if (ctx.monitor_fd >= 0)
                        unregister_from_monitor(ctx.monitor_fd, run_target->id, run_target->host_pid);
                    snprintf(resp.message, sizeof(resp.message), "container %s exit_code=%d", run_target->id, run_target->exit_code);
                }
                resp.status = run_target ? run_target->exit_code : 1;
                pthread_mutex_unlock(&ctx.metadata_lock);
            } else {
                resp.status = 0;
                snprintf(resp.message, sizeof(resp.message), "started %s pid=%d", rec->id, rec->host_pid);
            }
        } else if (req.kind == CMD_PS) {
            size_t used = 0;
            pthread_mutex_lock(&ctx.metadata_lock);
            for (cur = ctx.containers; cur; cur = cur->next) {
                int n = snprintf(resp.message + used, sizeof(resp.message) - used,
                                 "%s pid=%d state=%s exit=%d signal=%d\n",
                                 cur->id, cur->host_pid, state_to_string(cur->state),
                                 cur->exit_code, cur->exit_signal);
                if (n <= 0 || (size_t)n >= sizeof(resp.message) - used)
                    break;
                used += (size_t)n;
            }
            pthread_mutex_unlock(&ctx.metadata_lock);
            resp.status = 0;
            if (used == 0)
                snprintf(resp.message, sizeof(resp.message), "no containers tracked");
        } else if (req.kind == CMD_LOGS) {
            char path[PATH_MAX];
            int fd;
            ssize_t n;
            snprintf(path, sizeof(path), "%s/%s.log", LOG_DIR, req.container_id);
            fd = open(path, O_RDONLY);
            if (fd < 0) {
                resp.status = 1;
                snprintf(resp.message, sizeof(resp.message), "no logs for %s", req.container_id);
            } else {
                n = read(fd, resp.message, sizeof(resp.message) - 1);
                close(fd);
                if (n < 0) {
                    resp.status = 1;
                    snprintf(resp.message, sizeof(resp.message), "failed to read logs");
                } else {
                    resp.status = 0;
                    resp.message[n] = '\0';
                }
            }
        } else if (req.kind == CMD_STOP) {
            pthread_mutex_lock(&ctx.metadata_lock);
            cur = find_container_by_id(&ctx, req.container_id);
            if (!cur || !running_or_starting(cur->state)) {
                pthread_mutex_unlock(&ctx.metadata_lock);
                resp.status = 1;
                snprintf(resp.message, sizeof(resp.message), "container not running: %s", req.container_id);
            } else {
                cur->stop_requested = 1;
                kill(cur->host_pid, SIGTERM);
                pthread_mutex_unlock(&ctx.metadata_lock);
                resp.status = 0;
                snprintf(resp.message, sizeof(resp.message), "stop requested for %s", req.container_id);
            }
        } else {
            resp.status = 1;
            snprintf(resp.message, sizeof(resp.message), "unsupported command kind");
        }

        send_all(client_fd, &resp, sizeof(resp));
        close(client_fd);
next_loop:
        ;
    }

cleanup:
    if (ctx.server_fd >= 0) {
        close(ctx.server_fd);
        unlink(CONTROL_PATH);
    }
    if (ctx.monitor_fd >= 0)
        close(ctx.monitor_fd);
    for (container_record_t *cur = ctx.containers; cur;) {
        container_record_t *next = cur->next;
        if (cur->producer_joinable)
            pthread_join(cur->producer_thread, NULL);
        free(cur);
        cur = next;
    }

    bounded_buffer_begin_shutdown(&ctx.log_buffer);
    if (logger_started)
        pthread_join(ctx.logger_thread, NULL);
    bounded_buffer_destroy(&ctx.log_buffer);
    pthread_mutex_destroy(&ctx.metadata_lock);
    return 0;
}

/*
 * TODO:
 * Implement the client-side control request path.
 *
 * The CLI commands should use a second IPC mechanism distinct from the
 * logging pipe. A UNIX domain socket is the most direct option, but a
 * FIFO or shared memory design is also acceptable if justified.
 */
static int send_control_request(const control_request_t *req)
{
    int fd;
    struct sockaddr_un addr;
    control_response_t resp;

    fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) {
        perror("socket");
        return 1;
    }

    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    strncpy(addr.sun_path, CONTROL_PATH, sizeof(addr.sun_path) - 1);

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        perror("connect supervisor");
        close(fd);
        return 1;
    }

    if (send_all(fd, req, sizeof(*req)) != 0) {
        perror("send request");
        close(fd);
        return 1;
    }

    if (recv_all(fd, &resp, sizeof(resp)) != 0) {
        perror("recv response");
        close(fd);
        return 1;
    }

    if (resp.message[0] != '\0')
        printf("%s\n", resp.message);
    close(fd);
    return resp.status == 0 ? 0 : resp.status;
}

static int cmd_start(int argc, char *argv[])
{
    control_request_t req;

    if (argc < 5) {
        fprintf(stderr,
                "Usage: %s start <id> <container-rootfs> <command> [--soft-mib N] [--hard-mib N] [--nice N]\n",
                argv[0]);
        return 1;
    }

    memset(&req, 0, sizeof(req));
    req.kind = CMD_START;
    strncpy(req.container_id, argv[2], sizeof(req.container_id) - 1);
    strncpy(req.rootfs, argv[3], sizeof(req.rootfs) - 1);
    strncpy(req.command, argv[4], sizeof(req.command) - 1);
    req.soft_limit_bytes = DEFAULT_SOFT_LIMIT;
    req.hard_limit_bytes = DEFAULT_HARD_LIMIT;

    if (parse_optional_flags(&req, argc, argv, 5) != 0)
        return 1;

    return send_control_request(&req);
}

static int cmd_run(int argc, char *argv[])
{
    control_request_t req;

    if (argc < 5) {
        fprintf(stderr,
                "Usage: %s run <id> <container-rootfs> <command> [--soft-mib N] [--hard-mib N] [--nice N]\n",
                argv[0]);
        return 1;
    }

    memset(&req, 0, sizeof(req));
    req.kind = CMD_RUN;
    strncpy(req.container_id, argv[2], sizeof(req.container_id) - 1);
    strncpy(req.rootfs, argv[3], sizeof(req.rootfs) - 1);
    strncpy(req.command, argv[4], sizeof(req.command) - 1);
    req.soft_limit_bytes = DEFAULT_SOFT_LIMIT;
    req.hard_limit_bytes = DEFAULT_HARD_LIMIT;

    if (parse_optional_flags(&req, argc, argv, 5) != 0)
        return 1;

    return send_control_request(&req);
}

static int cmd_ps(void)
{
    control_request_t req;

    memset(&req, 0, sizeof(req));
    req.kind = CMD_PS;

    return send_control_request(&req);
}

static int cmd_logs(int argc, char *argv[])
{
    control_request_t req;

    if (argc < 3) {
        fprintf(stderr, "Usage: %s logs <id>\n", argv[0]);
        return 1;
    }

    memset(&req, 0, sizeof(req));
    req.kind = CMD_LOGS;
    strncpy(req.container_id, argv[2], sizeof(req.container_id) - 1);

    return send_control_request(&req);
}

static int cmd_stop(int argc, char *argv[])
{
    control_request_t req;

    if (argc < 3) {
        fprintf(stderr, "Usage: %s stop <id>\n", argv[0]);
        return 1;
    }

    memset(&req, 0, sizeof(req));
    req.kind = CMD_STOP;
    strncpy(req.container_id, argv[2], sizeof(req.container_id) - 1);

    return send_control_request(&req);
}

int main(int argc, char *argv[])
{
    if (argc < 2) {
        usage(argv[0]);
        return 1;
    }

    if (strcmp(argv[1], "supervisor") == 0) {
        if (argc < 3) {
            fprintf(stderr, "Usage: %s supervisor <base-rootfs>\n", argv[0]);
            return 1;
        }
        return run_supervisor(argv[2]);
    }

    if (strcmp(argv[1], "start") == 0)
        return cmd_start(argc, argv);

    if (strcmp(argv[1], "run") == 0)
        return cmd_run(argc, argv);

    if (strcmp(argv[1], "ps") == 0)
        return cmd_ps();

    if (strcmp(argv[1], "logs") == 0)
        return cmd_logs(argc, argv);

    if (strcmp(argv[1], "stop") == 0)
        return cmd_stop(argc, argv);

    usage(argv[0]);
    return 1;
}
