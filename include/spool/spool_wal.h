/* SPDX-License-Identifier: MIT OR Apache-2.0 */
#ifndef SPOOL_WAL_H
#define SPOOL_WAL_H

#include "spool_abi.h"

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define SPOOL_WAL_VERSION 1u
#define SPOOL_WAL_MAGIC UINT64_C(0x53504f4f4c57414c)

enum spool_wal_record_kind {
    SPOOL_WAL_RESERVE = 1,
    SPOOL_WAL_COMMIT = 2,
    SPOOL_WAL_RELEASE = 3
};

enum spool_wal_status {
    SPOOL_WAL_OK = 0,
    SPOOL_WAL_INVALID_ARGUMENT = -22,
    SPOOL_WAL_IO_ERROR = -5,
    SPOOL_WAL_CORRUPT = -84,
    SPOOL_WAL_FULL = -28,
    SPOOL_WAL_CONFLICT = -17,
    SPOOL_WAL_NOT_FOUND = -2,
    SPOOL_WAL_STALE_LEASE = -116
};

typedef struct spool_wal_record {
    uint64_t magic;
    uint32_t version;
    uint32_t kind;
    uint64_t sequence;
    spool_workflow_key key;
    uint64_t lease_token;
    uint64_t lease_generation;
    uint64_t commit_sequence;
    uint64_t checksum;
} spool_wal_record;

typedef struct spool_wal_entry {
    spool_workflow_key key;
    uint64_t lease_token;
    uint64_t lease_generation;
    uint64_t commit_sequence;
    uint8_t reserved;
    uint8_t committed;
} spool_wal_entry;

typedef struct spool_wal_store {
    int fd;
    uint64_t next_sequence;
    uint64_t records;
    uint64_t recovered_records;
    uint64_t truncated_bytes;
    spool_wal_entry *entries;
    size_t entry_count;
    size_t entry_capacity;
} spool_wal_store;

int spool_wal_open(spool_wal_store *store, const char *path, size_t entry_capacity);
int spool_wal_replay(spool_wal_store *store);
int spool_wal_close(spool_wal_store *store);
int spool_wal_reserve(spool_wal_store *store, const spool_workflow_key *key,
                      uint64_t lease_token, uint64_t lease_generation);
int spool_wal_commit(spool_wal_store *store, const spool_workflow_key *key,
                     uint64_t lease_token, uint64_t lease_generation,
                     uint64_t commit_sequence);
int spool_wal_release(spool_wal_store *store, const spool_workflow_key *key,
                      uint64_t lease_token, uint64_t lease_generation);
int spool_wal_lookup(const spool_wal_store *store, const spool_workflow_key *key,
                     spool_wal_entry *out);
int spool_wal_host_adapter(spool_wal_store *store, const spool_host_limits *limits,
                           spool_host_adapter *out);
int spool_wal_durable_host_adapter(spool_wal_store *store, const spool_host_limits *limits,
                                   spool_durable_host_adapter *out);

#ifdef __cplusplus
}
#endif

#endif
