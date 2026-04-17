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

#include "monitor_ioctl.h"

#define STACK_SIZE (1024 * 1024)
#define CONTAINER_ID_LEN 32
#define CONTROL_PATH "/tmp/mini_runtime.sock"
#define LOG_DIR "logs"
#define CONTROL_MESSAGE_LEN 256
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
    pid_t host_pid;
    time_t started_at;
    container_state_t state;
    unsigned long soft_limit_bytes;
    unsigned long hard_limit_bytes;
    int exit_code;
    int exit_signal;
    char log_path[PATH_MAX];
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

typedef struct {
    int server_fd;
    int monitor_fd;
    int should_stop;
    pthread_t logger_thread;
    bounded_buffer_t log_buffer;
    pthread_mutex_t metadata_lock;
    container_record_t *containers;
} supervisor_ctx_t;

// used to pass data safely to producer thread and to avoid race conditions by passing thread-safe arguments instead of using shared stack variables.
typedef struct {
    int fd;
    char container_id[CONTAINER_ID_LEN];
    supervisor_ctx_t *ctx;
} producer_args_t;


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


    // global pointer so signal handler can access supervisor data
    static supervisor_ctx_t *global_ctx = NULL;


    // ---------------- SIGNAL HANDLER ----------------
    void handle_sigchld(int sig)
    {
        (void)sig;

        int status;
        pid_t pid;

        // reap all finished child processes
        while ((pid = waitpid(-1, &status, WNOHANG)) > 0) {

            pthread_mutex_lock(&global_ctx->metadata_lock);

            container_record_t *curr = global_ctx->containers;

            while (curr) {
                if (curr->host_pid == pid) {

                    // check exit type
                    if (WIFEXITED(status)) {
                        curr->state = CONTAINER_EXITED;
                        curr->exit_code = WEXITSTATUS(status);
                    }
                    else if (WIFSIGNALED(status)) {
                        curr->state = CONTAINER_KILLED;
                        curr->exit_signal = WTERMSIG(status);
                    }

                    printf("Container %s exited (PID %d)\n",
                           curr->id, pid);

                    break;
                }
                curr = curr->next;
            }

            pthread_mutex_unlock(&global_ctx->metadata_lock);
        }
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

    // wait if buffer is full
    while (buffer->count == LOG_BUFFER_CAPACITY && !buffer->shutting_down) {
        pthread_cond_wait(&buffer->not_full, &buffer->mutex);
    }

    // if shutting down, stop
    if (buffer->shutting_down) {
        pthread_mutex_unlock(&buffer->mutex);
        return -1;
    }

    // insert item
    buffer->items[buffer->tail] = *item;
    buffer->tail = (buffer->tail + 1) % LOG_BUFFER_CAPACITY;
    buffer->count++;

    // signal consumer that buffer has data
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

    // wait if buffer is empty
    while (buffer->count == 0 && !buffer->shutting_down) {
        pthread_cond_wait(&buffer->not_empty, &buffer->mutex);
    }

    // if shutting down and empty → exit
    if (buffer->count == 0 && buffer->shutting_down) {
        pthread_mutex_unlock(&buffer->mutex);
        return -1;
    }

    // remove item
    *item = buffer->items[buffer->head];
    buffer->head = (buffer->head + 1) % LOG_BUFFER_CAPACITY;
    buffer->count--;

    // signal producer space is available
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

    while (1) {

        // get log item from buffer
        if (bounded_buffer_pop(&ctx->log_buffer, &item) < 0) {
            break; // shutdown
        }

        // create logs directory if not exists
        mkdir(LOG_DIR, 0777);
        
        // open file in append mode
        // Safety: force null-termination in case strncpy filled the buffer
        // completely without adding a '\0' at the end
        item.container_id[sizeof(item.container_id) - 1] = '\0';


        // create file path: logs/<id>.log
        char filepath[PATH_MAX];
        snprintf(filepath, sizeof(filepath), "%s/%s.log",
                 LOG_DIR, item.container_id);

        // open file in append mode
        int fd = open(filepath, O_WRONLY | O_CREAT | O_APPEND, 0666);
        if (fd < 0) {
            perror("open log file failed");
            continue;
        }

        // write log data
        write(fd, item.data, item.length);

        close(fd);
    }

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
    // get config passed from parent
    child_config_t *config = (child_config_t *)arg;

    // set hostname (just for isolation demo)
    sethostname("container", 9);

    // change root filesystem
    if (chroot(config->rootfs) < 0) {
        perror("chroot failed");
        return 1;
    }

    // move to root directory inside container
    if (chdir("/") < 0) {
        perror("chdir failed");
        return 1;
    }

    // mount /proc so commands like ps work
    if (mount("proc", "/proc", "proc", 0, NULL) < 0) {
        perror("mount /proc failed");
        return 1;
    }

    // execute the given command (like /bin/sh)
    char *args[] = {config->command, NULL};
    
    // redirect stdout to pipe
    dup2(config->log_write_fd, STDOUT_FILENO);

    // redirect stderr to same pipe
    dup2(config->log_write_fd, STDERR_FILENO);

    // close original fd after duplication
    close(config->log_write_fd);

    execvp(args[0], args);

    // only runs if exec fails
    perror("exec failed");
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
    global_ctx = &ctx;  // so signal handler can access containers
    int rc;

    memset(&ctx, 0, sizeof(ctx));
    ctx.server_fd = -1;
    ctx.monitor_fd = -1;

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
    
    // start logging thread
    pthread_create(&ctx.logger_thread, NULL, logging_thread, &ctx);

    /*
     * TODO:
     *   1) open /dev/container_monitor
     *   2) create the control socket / FIFO / shared-memory channel
     *   3) install SIGCHLD / SIGINT / SIGTERM handling
     *   4) spawn the logger thread
     *   5) enter the supervisor event loop
     */
      printf("Supervisor started with rootfs: %s\n", rootfs);

    // create FIFO for communication
    unlink("/tmp/engine_fifo");

    // Supervisor runs as root, but CLI runs as normal user, so FIFO permissions must allow cross-user communication
    if (mkfifo("/tmp/engine_fifo", 0666) < 0 && errno != EEXIST) {
        perror("mkfifo");
        return 1;
    }

    // explicitly set permissions using chmod if needed
    chmod("/tmp/engine_fifo", 0666);

    int fd = open("/tmp/engine_fifo", O_RDONLY);
    if (fd < 0) {
        perror("open fifo");
        return 1;
    }

    char buffer[256];
    signal(SIGCHLD, handle_sigchld);
    
    // open kernel monitor device
    ctx.monitor_fd = open("/dev/container_monitor", O_RDWR);
    if (ctx.monitor_fd < 0) {
        perror("failed to open monitor device");
    }

    while (1) {
        int n = read(fd, buffer, sizeof(buffer) - 1);
        if (n > 0) {
            buffer[n] = '\0';
            // parse incoming command
            int kind;
            char id[50], rootfs[200], cmd[200];

            // simple parsing (since we sent space-separated values)
            sscanf(buffer, "%d %s %s %s", &kind, id, rootfs, cmd);

            // check command type
            if (kind == CMD_START) {

                printf("Starting container: %s\n", id);

                // allocate stack for clone
                char *stack = malloc(STACK_SIZE);
                if (!stack) {
                    perror("malloc failed");
                    continue;
                }

                // prepare child config
                child_config_t *config = malloc(sizeof(child_config_t));
                if (!config) {
                    perror("malloc failed");
                    free(stack);
                    continue;
                }

                strcpy(config->id, id);
                strcpy(config->rootfs, rootfs);
                strcpy(config->command, cmd);

                // flags for container isolation
                int flags = CLONE_NEWPID | CLONE_NEWUTS | CLONE_NEWNS | SIGCHLD;

                // create pipe for capturing container output
                int pipefd[2];
                if (pipe(pipefd) < 0) {
                    perror("pipe failed");
                    continue;
                }
                // pass write end to child
                config->log_write_fd = pipefd[1];

                // create container process
                pid_t pid = clone(child_fn, stack + STACK_SIZE, flags, config);

                if (pid < 0) {
                    perror("clone failed");
                    free(stack);
                    free(config);
                    continue;
                }
                
                // close write end in parent
                close(pipefd[1]);

                // read end will be used by supervisor
                int read_fd = pipefd[0];
                
                // create producer thread to read container output
                pthread_t producer_thread;

                void *producer_fn(void *arg)
                {
                    // updated from -> int fd = *(int *)arg;
                    producer_args_t *pargs = (producer_args_t *)arg;
                    int fd = pargs->fd;
                    
                    char buffer[LOG_CHUNK_SIZE];

                    while (1) {
                        int n = read(fd, buffer, sizeof(buffer));
                        if (n <= 0) break;

                        log_item_t item;
                        // changed from -> strncpy(item.container_id, id, sizeof(item.container_id));
                        
                        /* strncpy doesn't guarantee null termination if source fills
                         * the buffer exactly — subtract 1 and add '\0' manually */
                        strncpy(item.container_id, pargs->container_id, sizeof(item.container_id) - 1);
                        item.container_id[sizeof(item.container_id) - 1] = '\0';
                        
                        item.length = n;
                        memcpy(item.data, buffer, n);

                        //changed from -> bounded_buffer_push(&ctx.log_buffer, &item);
                        bounded_buffer_push(&pargs->ctx->log_buffer, &item);
                    }

                    close(fd);
                    /* free the args struct now that we are done with it —
                     * the parent thread must NOT free this */
                    free(pargs);
                    return NULL;
                }

                // start producer thread
                //changed producer creation from -> pthread_create(&producer_thread, NULL, producer_fn, &read_fd);
                producer_args_t *pargs = malloc(sizeof(producer_args_t));
                pargs->fd = read_fd;
                pargs->ctx = &ctx;
                
                /* use strncpy with explicit null-termination instead of strcpy
                 * to avoid overflow if id is longer than the buffer */
                strncpy(pargs->container_id, id, sizeof(pargs->container_id) - 1);
                pargs->container_id[sizeof(pargs->container_id) - 1] = '\0';

                pthread_create(&producer_thread, NULL, producer_fn, pargs);
                

                printf("Container %s started with PID %d\n", id, pid);
                // register this container with kernel module
                if (ctx.monitor_fd >= 0) {
                    if (register_with_monitor(ctx.monitor_fd,
                                              id,
                                              pid,
                                              DEFAULT_SOFT_LIMIT,
                                              DEFAULT_HARD_LIMIT) < 0) {
                        perror("monitor register failed");
                    }
                }
                // create a new container record
                container_record_t *new_container = malloc(sizeof(container_record_t));
                if (!new_container) {
                    perror("malloc failed");
                    continue;
                }

                // fill details
                strcpy(new_container->id, id);
                new_container->host_pid = pid;
                new_container->started_at = time(NULL);
                new_container->state = CONTAINER_RUNNING;

                // insert at beginning of linked list (simple approach)
                pthread_mutex_lock(&ctx.metadata_lock);

                new_container->next = ctx.containers;
                ctx.containers = new_container;

                pthread_mutex_unlock(&ctx.metadata_lock);
            }
            else if (kind == CMD_PS) {

                pthread_mutex_lock(&ctx.metadata_lock);

                container_record_t *curr = ctx.containers;

                printf("----- Containers -----\n");

                while (curr) {
                    printf("ID: %s | PID: %d | State: %s\n",
                           curr->id,
                           curr->host_pid,
                           state_to_string(curr->state));
                    curr = curr->next;
                }

                pthread_mutex_unlock(&ctx.metadata_lock);
            }
            else if (kind == CMD_STOP) {

                pthread_mutex_lock(&ctx.metadata_lock);

                container_record_t *curr = ctx.containers;

                while (curr) {
                    if (strcmp(curr->id, id) == 0) {

                        printf("Stopping container: %s (PID %d)\n",
                               curr->id, curr->host_pid);

                        // send SIGTERM (graceful stop)
                        kill(curr->host_pid, SIGTERM);

                        curr->state = CONTAINER_STOPPED;

                        break;
                    }
                    curr = curr->next;
                }

                if (!curr) {
                    printf("Container not found: %s\n", id);
                }

                pthread_mutex_unlock(&ctx.metadata_lock);
            }
            else {
                printf("Unknown command\n");
            }
        }
    }
    bounded_buffer_begin_shutdown(&ctx.log_buffer);
    bounded_buffer_destroy(&ctx.log_buffer);
    pthread_mutex_destroy(&ctx.metadata_lock);
    return 1;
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
    // open FIFO in write mode
    int fd = open("/tmp/engine_fifo", O_WRONLY);
    if (fd < 0) {
        perror("open fifo failed");
        return 1;
    }

    char buffer[256];

    // convert request into simple string (easy parsing)
    // format: start alpha ./rootfs-alpha /bin/sh
    snprintf(buffer, sizeof(buffer), "%d %s %s %s",
             req->kind,
             req->container_id,
             req->rootfs,
             req->command);

    // send command to supervisor
    write(fd, buffer, strlen(buffer));

    close(fd);
    return 0;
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

    /*
     * TODO:
     * The supervisor should respond with container metadata.
     * Keep the rendering format simple enough for demos and debugging.
     */
    printf("Expected states include: %s, %s, %s, %s, %s\n",
           state_to_string(CONTAINER_STARTING),
           state_to_string(CONTAINER_RUNNING),
           state_to_string(CONTAINER_STOPPED),
           state_to_string(CONTAINER_KILLED),
           state_to_string(CONTAINER_EXITED));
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
