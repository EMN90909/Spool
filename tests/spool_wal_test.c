/* SPDX-License-Identifier: MIT OR Apache-2.0 */
#include "spool/spool_wal.h"

#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static void require_true(int condition, const char *message) {
    if (!condition) {
        fprintf(stderr, "SPOOL_WAL_FAIL: %s\n", message);
        exit(EXIT_FAILURE);
    }
}

int main(void) {
    char path[] = "/tmp/spool-wal-test-XXXXXX";
    const int seed_fd = mkstemp(path);
    require_true(seed_fd >= 0, "create temporary WAL path");
    close(seed_fd);
    unlink(path);

    const spool_workflow_key key = {7, 501, 88};
    spool_wal_store store;
    require_true(spool_wal_open(&store, path, 32) == SPOOL_WAL_OK, "open WAL");
    require_true(spool_wal_reserve(&store, &key, 9001, 1) == SPOOL_WAL_OK,
                 "reserve effect");
    require_true(spool_wal_commit(&store, &key, 9001, 1, 42) == SPOOL_WAL_OK,
                 "append atomic commit marker");
    require_true(spool_wal_commit(&store, &key, 9001, 1, 43) == SPOOL_WAL_CONFLICT,
                 "reject duplicate committed effect");
    require_true(spool_wal_close(&store) == SPOOL_WAL_OK, "close WAL");

    const int tail_fd = open(path, O_WRONLY | O_APPEND);
    require_true(tail_fd >= 0, "open WAL for torn-tail probe");
    const unsigned char torn_tail[] = {0x53, 0x50, 0x4f, 0x4f, 0x4c};
    require_true(write(tail_fd, torn_tail, sizeof(torn_tail)) == (ssize_t)sizeof(torn_tail),
                 "write incomplete tail");
    close(tail_fd);

    require_true(spool_wal_open(&store, path, 32) == SPOOL_WAL_OK,
                 "reopen and replay WAL");
    spool_wal_entry entry;
    require_true(spool_wal_lookup(&store, &key, &entry) == SPOOL_WAL_OK,
                 "replay committed entry");
    require_true(entry.committed && entry.commit_sequence == 42,
                 "committed marker survives restart");
    require_true(store.truncated_bytes == sizeof(torn_tail),
                 "truncate incomplete tail without losing prior records");
    require_true(spool_wal_reserve(&store, &key, 9002, 2) == SPOOL_WAL_CONFLICT,
                 "replayed commit fences a new lease");

    spool_host_limits limits = {1048576, 4194304, 30000, 60000, 1000, 0};
    spool_host_adapter adapter;
    require_true(spool_wal_host_adapter(&store, &limits, &adapter) == SPOOL_WAL_OK,
                 "construct stable host adapter");
    require_true(spool_host_adapter_valid(&adapter), "validate stable host adapter");
    spool_durable_host_adapter fenced_adapter;
    require_true(spool_wal_durable_host_adapter(&store, &limits, &fenced_adapter) == SPOOL_WAL_OK,
                 "construct fenced durable host adapter");
    require_true(spool_durable_host_adapter_valid(&fenced_adapter),
                 "validate fenced durable host adapter");
    require_true(spool_wal_close(&store) == SPOOL_WAL_OK, "final close WAL");
    unlink(path);
    puts("SPOOL_WAL_PASS");
    return EXIT_SUCCESS;
}
