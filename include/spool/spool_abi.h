/* SPDX-License-Identifier: MIT OR Apache-2.0 */
#ifndef SPOOL_ABI_H
#define SPOOL_ABI_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define SPOOL_ABI_VERSION 1u
#define SPOOL_STATUS_OK 0
#define SPOOL_STATUS_INVALID_ARGUMENT (-22)
#define SPOOL_STATUS_BUSY (-16)
#define SPOOL_STATUS_TIMEOUT (-110)
#define SPOOL_STATUS_PERMISSION (-13)
#define SPOOL_STATUS_CONFLICT (-17)

typedef struct spool_workflow_key {
    uint64_t tenant_id;
    uint64_t workflow_id;
    uint64_t effect_key;
} spool_workflow_key;

typedef struct spool_host_limits {
    uint64_t max_request_bytes;
    uint64_t max_result_bytes;
    uint64_t request_timeout_ms;
    uint64_t lease_timeout_ms;
    uint32_t max_concurrent_io;
    uint32_t reserved;
} spool_host_limits;

typedef int64_t (*spool_clock_now_ms_fn)(void *user_data);
typedef int (*spool_append_commit_fn)(void *user_data, const spool_workflow_key *key, uint64_t sequence);
typedef int (*spool_reserve_effect_fn)(void *user_data, const spool_workflow_key *key, uint64_t lease_token);
typedef int (*spool_release_effect_fn)(void *user_data, const spool_workflow_key *key, uint64_t lease_token);
typedef int (*spool_audit_event_fn)(void *user_data, const spool_workflow_key *key, int event_kind, int status);

/*
 * Host adapters are intentionally callbacks, not hidden dependencies. A
 * PostgreSQL, SQLite/WAL, or in-memory adapter may implement this contract;
 * Spool policy must not assume one storage engine or one event-loop library.
 */
typedef struct spool_host_adapter {
    uint32_t abi_version;
    void *user_data;
    spool_clock_now_ms_fn clock_now_ms;
    spool_append_commit_fn append_commit;
    spool_reserve_effect_fn reserve_effect;
    spool_release_effect_fn release_effect;
    spool_audit_event_fn audit_event;
    spool_host_limits limits;
} spool_host_adapter;

/*
 * Fenced adapter ABI. Version 1 intentionally remains available for simple
 * hosts, but durable adapters should use this boundary so a lease generation
 * cannot be lost between claim, effect reservation and commit.
 */
#define SPOOL_DURABLE_ABI_VERSION 1u
typedef int (*spool_reserve_effect_fenced_fn)(void *user_data, const spool_workflow_key *key,
                                              uint64_t lease_token, uint64_t lease_generation);
typedef int (*spool_commit_effect_fenced_fn)(void *user_data, const spool_workflow_key *key,
                                             uint64_t lease_token, uint64_t lease_generation,
                                             uint64_t sequence);
typedef int (*spool_release_effect_fenced_fn)(void *user_data, const spool_workflow_key *key,
                                              uint64_t lease_token, uint64_t lease_generation);

typedef struct spool_durable_host_adapter {
    uint32_t abi_version;
    void *user_data;
    spool_clock_now_ms_fn clock_now_ms;
    spool_reserve_effect_fenced_fn reserve_effect;
    spool_commit_effect_fenced_fn commit_effect;
    spool_release_effect_fenced_fn release_effect;
    spool_audit_event_fn audit_event;
    spool_host_limits limits;
} spool_durable_host_adapter;

static inline int spool_workflow_key_valid(const spool_workflow_key *key) {
    return key != NULL && key->tenant_id != 0u && key->workflow_id != 0u && key->effect_key != 0u;
}

static inline int spool_host_adapter_valid(const spool_host_adapter *adapter) {
    return adapter != NULL && adapter->abi_version == SPOOL_ABI_VERSION &&
           adapter->clock_now_ms != NULL && adapter->append_commit != NULL &&
           adapter->reserve_effect != NULL && adapter->release_effect != NULL &&
           adapter->audit_event != NULL && adapter->limits.max_request_bytes != 0u &&
           adapter->limits.max_result_bytes >= adapter->limits.max_request_bytes &&
           adapter->limits.request_timeout_ms != 0u &&
           adapter->limits.lease_timeout_ms >= adapter->limits.request_timeout_ms &&
           adapter->limits.max_concurrent_io != 0u;
}

static inline int spool_durable_host_adapter_valid(const spool_durable_host_adapter *adapter) {
    return adapter != NULL && adapter->abi_version == SPOOL_DURABLE_ABI_VERSION &&
           adapter->clock_now_ms != NULL && adapter->reserve_effect != NULL &&
           adapter->commit_effect != NULL && adapter->release_effect != NULL &&
           adapter->audit_event != NULL && adapter->limits.max_request_bytes != 0u &&
           adapter->limits.max_result_bytes >= adapter->limits.max_request_bytes &&
           adapter->limits.request_timeout_ms != 0u &&
           adapter->limits.lease_timeout_ms >= adapter->limits.request_timeout_ms &&
           adapter->limits.max_concurrent_io != 0u;
}

#ifdef __cplusplus
}
#endif

#endif
