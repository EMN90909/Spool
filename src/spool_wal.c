/* SPDX-License-Identifier: MIT OR Apache-2.0 */
#include "spool/spool_wal.h"

#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

static uint64_t spool_wal_hash(const spool_wal_record *record) {
    const unsigned char *bytes = (const unsigned char *)record;
    const size_t checksum_offset = offsetof(spool_wal_record, checksum);
    uint64_t hash = UINT64_C(1469598103934665603);
    for (size_t i = 0; i < checksum_offset; ++i) {
        hash ^= (uint64_t)bytes[i];
        hash *= UINT64_C(1099511628211);
    }
    return hash;
}

static int spool_wal_key_equal(const spool_workflow_key *a,
                               const spool_workflow_key *b) {
    return a != NULL && b != NULL && a->tenant_id == b->tenant_id &&
           a->workflow_id == b->workflow_id && a->effect_key == b->effect_key;
}

static ssize_t spool_wal_read_full(int fd, void *buffer, size_t size, off_t offset) {
    size_t done = 0;
    while (done < size) {
        const ssize_t n = pread(fd, (unsigned char *)buffer + done, size - done,
                                offset + (off_t)done);
        if (n == 0) return (ssize_t)done;
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) return -1;
        done += (size_t)n;
    }
    return (ssize_t)done;
}

static int spool_wal_write_full(int fd, const void *buffer, size_t size) {
    const unsigned char *bytes = (const unsigned char *)buffer;
    size_t done = 0;
    while (done < size) {
        const ssize_t n = write(fd, bytes + done, size - done);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return SPOOL_WAL_IO_ERROR;
        done += (size_t)n;
    }
    return SPOOL_WAL_OK;
}

static int spool_wal_find(const spool_wal_store *store,
                          const spool_workflow_key *key) {
    if (store == NULL || key == NULL) return -1;
    for (size_t i = 0; i < store->entry_count; ++i) {
        if (spool_wal_key_equal(&store->entries[i].key, key)) return (int)i;
    }
    return -1;
}

static int spool_wal_get_or_add(spool_wal_store *store,
                                const spool_workflow_key *key) {
    const int existing = spool_wal_find(store, key);
    if (existing >= 0) return existing;
    if (store->entry_count >= store->entry_capacity) return SPOOL_WAL_FULL;
    const size_t index = store->entry_count++;
    memset(&store->entries[index], 0, sizeof(store->entries[index]));
    store->entries[index].key = *key;
    return (int)index;
}

static int spool_wal_apply(spool_wal_store *store, const spool_wal_record *record) {
    const int index = spool_wal_get_or_add(store, &record->key);
    if (index < 0) return index;
    spool_wal_entry *entry = &store->entries[index];
    if (record->kind == SPOOL_WAL_RESERVE) {
        if (entry->committed) return SPOOL_WAL_CONFLICT;
        entry->reserved = 1;
        entry->lease_token = record->lease_token;
        entry->lease_generation = record->lease_generation;
        return SPOOL_WAL_OK;
    }
    if (record->kind == SPOOL_WAL_COMMIT) {
        if (!entry->reserved || entry->committed ||
            entry->lease_token != record->lease_token ||
            entry->lease_generation != record->lease_generation) {
            return SPOOL_WAL_CONFLICT;
        }
        entry->committed = 1;
        entry->commit_sequence = record->commit_sequence;
        return SPOOL_WAL_OK;
    }
    if (record->kind == SPOOL_WAL_RELEASE) {
        if (entry->committed || !entry->reserved ||
            entry->lease_token != record->lease_token ||
            entry->lease_generation != record->lease_generation) {
            return SPOOL_WAL_CONFLICT;
        }
        memset(entry, 0, sizeof(*entry));
        entry->key = record->key;
        return SPOOL_WAL_OK;
    }
    return SPOOL_WAL_CORRUPT;
}

static int spool_wal_append(spool_wal_store *store, uint32_t kind,
                            const spool_workflow_key *key, uint64_t lease_token,
                            uint64_t lease_generation, uint64_t commit_sequence) {
    spool_wal_record record;
    memset(&record, 0, sizeof(record));
    record.magic = SPOOL_WAL_MAGIC;
    record.version = SPOOL_WAL_VERSION;
    record.kind = kind;
    record.sequence = store->next_sequence++;
    record.key = *key;
    record.lease_token = lease_token;
    record.lease_generation = lease_generation;
    record.commit_sequence = commit_sequence;
    record.checksum = spool_wal_hash(&record);
    if (spool_wal_write_full(store->fd, &record, sizeof(record)) != SPOOL_WAL_OK) {
        store->next_sequence--;
        return SPOOL_WAL_IO_ERROR;
    }
    if (fsync(store->fd) != 0) {
        store->next_sequence--;
        return SPOOL_WAL_IO_ERROR;
    }
    const int applied = spool_wal_apply(store, &record);
    if (applied != SPOOL_WAL_OK) return applied;
    store->records++;
    return SPOOL_WAL_OK;
}

int spool_wal_replay(spool_wal_store *store) {
    if (store == NULL || store->fd < 0) return SPOOL_WAL_INVALID_ARGUMENT;
    if (lseek(store->fd, 0, SEEK_SET) < 0) return SPOOL_WAL_IO_ERROR;
    store->entry_count = 0;
    store->records = 0;
    store->recovered_records = 0;
    store->truncated_bytes = 0;
    store->next_sequence = 1;
    off_t offset = 0;
    for (;;) {
        spool_wal_record record;
        const ssize_t n = spool_wal_read_full(store->fd, &record, sizeof(record), offset);
        if (n == 0) break;
        if (n != (ssize_t)sizeof(record)) {
            if (ftruncate(store->fd, offset) != 0) return SPOOL_WAL_IO_ERROR;
            store->truncated_bytes += (uint64_t)n;
            break;
        }
        if (record.magic != SPOOL_WAL_MAGIC || record.version != SPOOL_WAL_VERSION ||
            record.sequence == 0 || record.checksum != spool_wal_hash(&record)) {
            if (ftruncate(store->fd, offset) != 0) return SPOOL_WAL_IO_ERROR;
            store->truncated_bytes += sizeof(record);
            break;
        }
        if (spool_wal_apply(store, &record) != SPOOL_WAL_OK) return SPOOL_WAL_CORRUPT;
        store->records++;
        store->recovered_records++;
        if (record.sequence >= store->next_sequence) store->next_sequence = record.sequence + 1;
        offset += (off_t)sizeof(record);
    }
    if (lseek(store->fd, 0, SEEK_END) < 0) return SPOOL_WAL_IO_ERROR;
    return SPOOL_WAL_OK;
}

int spool_wal_open(spool_wal_store *store, const char *path, size_t entry_capacity) {
    if (store == NULL || path == NULL || path[0] == '\0' || entry_capacity == 0) {
        return SPOOL_WAL_INVALID_ARGUMENT;
    }
    memset(store, 0, sizeof(*store));
    store->fd = -1;
    store->entry_capacity = entry_capacity;
    store->entries = calloc(entry_capacity, sizeof(*store->entries));
    if (store->entries == NULL) return SPOOL_WAL_IO_ERROR;
    store->fd = open(path, O_RDWR | O_CREAT | O_APPEND, 0600);
    if (store->fd < 0) {
        free(store->entries);
        store->entries = NULL;
        return SPOOL_WAL_IO_ERROR;
    }
    const int status = spool_wal_replay(store);
    if (status != SPOOL_WAL_OK) {
        close(store->fd);
        free(store->entries);
        memset(store, 0, sizeof(*store));
        store->fd = -1;
    }
    return status;
}

int spool_wal_close(spool_wal_store *store) {
    if (store == NULL) return SPOOL_WAL_INVALID_ARGUMENT;
    int status = SPOOL_WAL_OK;
    if (store->fd >= 0 && fsync(store->fd) != 0) status = SPOOL_WAL_IO_ERROR;
    if (store->fd >= 0 && close(store->fd) != 0) status = SPOOL_WAL_IO_ERROR;
    free(store->entries);
    memset(store, 0, sizeof(*store));
    store->fd = -1;
    return status;
}

int spool_wal_lookup(const spool_wal_store *store, const spool_workflow_key *key,
                     spool_wal_entry *out) {
    if (store == NULL || !spool_workflow_key_valid(key) || out == NULL) {
        return SPOOL_WAL_INVALID_ARGUMENT;
    }
    const int index = spool_wal_find(store, key);
    if (index < 0) return SPOOL_WAL_NOT_FOUND;
    *out = store->entries[index];
    return SPOOL_WAL_OK;
}

int spool_wal_reserve(spool_wal_store *store, const spool_workflow_key *key,
                      uint64_t lease_token, uint64_t lease_generation) {
    if (store == NULL || !spool_workflow_key_valid(key) || lease_token == 0 ||
        lease_generation == 0) return SPOOL_WAL_INVALID_ARGUMENT;
    spool_wal_entry entry;
    const int lookup = spool_wal_lookup(store, key, &entry);
    if (lookup == SPOOL_WAL_OK) {
        if (entry.committed) return SPOOL_WAL_CONFLICT;
        if (entry.reserved && (entry.lease_token != lease_token ||
                               entry.lease_generation != lease_generation)) {
            return SPOOL_WAL_STALE_LEASE;
        }
        if (entry.reserved) return SPOOL_WAL_CONFLICT;
    } else if (lookup != SPOOL_WAL_NOT_FOUND) {
        return lookup;
    }
    return spool_wal_append(store, SPOOL_WAL_RESERVE, key, lease_token,
                            lease_generation, 0);
}

int spool_wal_commit(spool_wal_store *store, const spool_workflow_key *key,
                     uint64_t lease_token, uint64_t lease_generation,
                     uint64_t commit_sequence) {
    if (store == NULL || !spool_workflow_key_valid(key) || lease_token == 0 ||
        lease_generation == 0 || commit_sequence == 0) return SPOOL_WAL_INVALID_ARGUMENT;
    spool_wal_entry entry;
    if (spool_wal_lookup(store, key, &entry) != SPOOL_WAL_OK) return SPOOL_WAL_NOT_FOUND;
    if (entry.committed) return SPOOL_WAL_CONFLICT;
    if (!entry.reserved || entry.lease_token != lease_token ||
        entry.lease_generation != lease_generation) return SPOOL_WAL_STALE_LEASE;
    return spool_wal_append(store, SPOOL_WAL_COMMIT, key, lease_token,
                            lease_generation, commit_sequence);
}

int spool_wal_release(spool_wal_store *store, const spool_workflow_key *key,
                      uint64_t lease_token, uint64_t lease_generation) {
    if (store == NULL || !spool_workflow_key_valid(key) || lease_token == 0 ||
        lease_generation == 0) return SPOOL_WAL_INVALID_ARGUMENT;
    spool_wal_entry entry;
    if (spool_wal_lookup(store, key, &entry) != SPOOL_WAL_OK) return SPOOL_WAL_NOT_FOUND;
    if (entry.committed) return SPOOL_WAL_CONFLICT;
    if (!entry.reserved || entry.lease_token != lease_token ||
        entry.lease_generation != lease_generation) return SPOOL_WAL_STALE_LEASE;
    return spool_wal_append(store, SPOOL_WAL_RELEASE, key, lease_token,
                            lease_generation, 0);
}

static int64_t spool_wal_clock_now_ms(void *user_data) {
    (void)user_data;
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) return -1;
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static int spool_wal_adapter_commit(void *user_data, const spool_workflow_key *key,
                                    uint64_t sequence) {
    spool_wal_store *store = (spool_wal_store *)user_data;
    spool_wal_entry entry;
    if (spool_wal_lookup(store, key, &entry) != SPOOL_WAL_OK) return SPOOL_WAL_NOT_FOUND;
    return spool_wal_commit(store, key, entry.lease_token, entry.lease_generation, sequence);
}

static int spool_wal_adapter_reserve(void *user_data, const spool_workflow_key *key,
                                     uint64_t lease_token) {
    return spool_wal_reserve((spool_wal_store *)user_data, key, lease_token, 1);
}

static int spool_wal_adapter_release(void *user_data, const spool_workflow_key *key,
                                     uint64_t lease_token) {
    spool_wal_store *store = (spool_wal_store *)user_data;
    spool_wal_entry entry;
    if (spool_wal_lookup(store, key, &entry) != SPOOL_WAL_OK) return SPOOL_WAL_NOT_FOUND;
    return spool_wal_release(store, key, lease_token, entry.lease_generation);
}

static int spool_wal_adapter_audit(void *user_data, const spool_workflow_key *key,
                                   int event_kind, int status) {
    (void)user_data;
    (void)key;
    (void)event_kind;
    (void)status;
    return SPOOL_WAL_OK;
}

static int spool_wal_adapter_reserve_fenced(void *user_data, const spool_workflow_key *key,
                                            uint64_t lease_token, uint64_t lease_generation) {
    return spool_wal_reserve((spool_wal_store *)user_data, key, lease_token, lease_generation);
}

static int spool_wal_adapter_commit_fenced(void *user_data, const spool_workflow_key *key,
                                           uint64_t lease_token, uint64_t lease_generation,
                                           uint64_t sequence) {
    return spool_wal_commit((spool_wal_store *)user_data, key, lease_token,
                            lease_generation, sequence);
}

static int spool_wal_adapter_release_fenced(void *user_data, const spool_workflow_key *key,
                                            uint64_t lease_token, uint64_t lease_generation) {
    return spool_wal_release((spool_wal_store *)user_data, key, lease_token, lease_generation);
}

int spool_wal_host_adapter(spool_wal_store *store, const spool_host_limits *limits,
                           spool_host_adapter *out) {
    if (store == NULL || limits == NULL || out == NULL) return SPOOL_WAL_INVALID_ARGUMENT;
    memset(out, 0, sizeof(*out));
    out->abi_version = SPOOL_ABI_VERSION;
    out->user_data = store;
    out->clock_now_ms = spool_wal_clock_now_ms;
    out->append_commit = spool_wal_adapter_commit;
    out->reserve_effect = spool_wal_adapter_reserve;
    out->release_effect = spool_wal_adapter_release;
    out->audit_event = spool_wal_adapter_audit;
    out->limits = *limits;
    return spool_host_adapter_valid(out) ? SPOOL_WAL_OK : SPOOL_WAL_INVALID_ARGUMENT;
}

int spool_wal_durable_host_adapter(spool_wal_store *store, const spool_host_limits *limits,
                                   spool_durable_host_adapter *out) {
    if (store == NULL || limits == NULL || out == NULL) return SPOOL_WAL_INVALID_ARGUMENT;
    memset(out, 0, sizeof(*out));
    out->abi_version = SPOOL_DURABLE_ABI_VERSION;
    out->user_data = store;
    out->clock_now_ms = spool_wal_clock_now_ms;
    out->reserve_effect = spool_wal_adapter_reserve_fenced;
    out->commit_effect = spool_wal_adapter_commit_fenced;
    out->release_effect = spool_wal_adapter_release_fenced;
    out->audit_event = spool_wal_adapter_audit;
    out->limits = *limits;
    return spool_durable_host_adapter_valid(out) ? SPOOL_WAL_OK : SPOOL_WAL_INVALID_ARGUMENT;
}
