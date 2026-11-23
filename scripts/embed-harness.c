// START_AI_HEADER
// MODULE: scripts/embed-harness.c
// PURPOSE: dlopen harness for the matrix-hs cdylib embedding API. Loads the cdylib,
//          calls mrgd_embed_start(data_dir, "127.0.0.1", port), polls
//          GET /_matrix/client/versions until 200, calls mrgd_embed_stop twice
//          (idempotency), and prints "EMBED PASS" as the last line.
// DEPENDENCIES: C99, dlopen (libdl), POSIX sockets
// PUBLIC_API: main(argc, argv) — argv[1]=cdylib path, argv[2]=data dir, argv[3]=port
// END_AI_HEADER

#define _DEFAULT_SOURCE
#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <dlfcn.h>
#include <errno.h>
#include <netinet/in.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

typedef uint64_t (*start_fn)(const char *data_dir, const char *bind, uint16_t port);
typedef void (*stop_fn)(uint64_t handle);

static void msleep(long ms) {
    struct timespec ts;
    ts.tv_sec = ms / 1000;
    ts.tv_nsec = (ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
}

static int free_port(void) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        return -1;
    }
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) { close(fd); return -1; }
    addr.sin_port = 0;
    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }
    socklen_t len = (socklen_t)sizeof(addr);
    if (getsockname(fd, (struct sockaddr *)&addr, &len) < 0) {
        close(fd);
        return -1;
    }
    int port = (int)ntohs(addr.sin_port);
    close(fd);
    return port;
}

/* Returns 1 when the versions endpoint answers 200, 0 otherwise, -1 on hard error. */
static int probe_versions(uint16_t port, int deadline_s) {
    const char *request =
        "GET /_matrix/client/versions HTTP/1.0\r\n"
        "Host: 127.0.0.1\r\n"
        "Connection: close\r\n"
        "\r\n";
    long end = (long)time(NULL) + deadline_s;
    for (;;) {
        long now = (long)time(NULL);
        if (now >= end) {
            return 0;
        }
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) {
            msleep(250);
            continue;
        }
        struct sockaddr_in addr;
        memset(&addr, 0, sizeof(addr));
        addr.sin_family = AF_INET;
        if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) { close(fd); return -1; }
        addr.sin_port = htons(port);
        struct timeval tv;
        tv.tv_sec = 3;
        tv.tv_usec = 0;
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
        if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
            close(fd);
            msleep(250);
            continue;
        }
        if (write(fd, request, strlen(request)) < 0) {
            close(fd);
            msleep(250);
            continue;
        }
        char buf[4096];
        size_t off = 0;
        while (off + 1 < sizeof(buf)) {
            ssize_t n = read(fd, buf + off, sizeof(buf) - 1 - off);
            if (n <= 0) {
                break;
            }
            off += (size_t)n;
        }
        close(fd);
        if (off > 0) {
            buf[off] = '\0';
            if (strstr(buf, " 200 ") != NULL || strstr(buf, " 200\r") != NULL ||
                strstr(buf, " 200\n") != NULL) {
                return 1;
            }
        }
        msleep(250);
    }
}

int main(int argc, char **argv) {
    if (argc < 4) {
        fprintf(stderr, "usage: %s <cdylib> <data_dir> <port>\n", argv[0]);
        return 2;
    }
    const char *cdylib = argv[1];
    const char *data_dir = argv[2];
    uint16_t requested_port = (uint16_t)atoi(argv[3]);

    void *lib = dlopen(cdylib, RTLD_NOW | RTLD_LOCAL);
    if (!lib) {
        fprintf(stderr, "embed-harness: dlopen %s failed: %s\n", cdylib, dlerror());
        return 2;
    }
    dlerror();
    start_fn start = (start_fn)(uintptr_t)dlsym(lib, "mrgd_embed_start");
    const char *err = dlerror();
    stop_fn stop = (stop_fn)(uintptr_t)dlsym(lib, "mrgd_embed_stop");
    if (err != NULL || start == NULL || stop == NULL) {
        fprintf(stderr, "embed-harness: dlsym failed: %s\n", err ? err : "missing symbol");
        dlclose(lib);
        return 2;
    }

    uint64_t handle = 0;
    uint16_t port = requested_port;
    int ok = 0;
    int attempts = (requested_port == 0) ? 5 : 1;
    for (int attempt = 0; attempt < attempts && !ok; attempt++) {
        if (requested_port == 0) {
            int p = free_port();
            if (p < 0) {
                fprintf(stderr, "embed-harness: could not allocate a free port\n");
                dlclose(lib);
                return 2;
            }
            port = (uint16_t)p;
        } else {
            port = requested_port;
        }
        handle = start(data_dir, "127.0.0.1", port);
        if (handle == 0) {
            continue;
        }
        if (probe_versions(port, 60) == 1) {
            ok = 1;
            break;
        }
        fprintf(stderr, "embed-harness: probe failed on port %u, retrying\n", (unsigned)port);
        stop(handle);
        handle = 0;
    }
    if (!ok || handle == 0) {
        fprintf(stderr, "embed-harness: mrgd_embed_start/probe failed\n");
        if (handle != 0) {
            stop(handle);
        }
        dlclose(lib);
        return 1;
    }

    stop(handle);   // first stop
    stop(handle);   // repeat stop must be idempotent

    printf("EMBED PASS\n");
    fflush(stdout);
    dlclose(lib);
    return 0;
}
