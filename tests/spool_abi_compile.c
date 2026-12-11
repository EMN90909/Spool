#include "spool/spool_abi.h"

static int64_t clock_now(void *user_data) { (void)user_data; return 1; }
static int append(void *u, const spool_workflow_key *k, uint64_t s) { (void)u; (void)k; (void)s; return SPOOL_STATUS_OK; }
static int reserve(void *u, const spool_workflow_key *k, uint64_t t) { (void)u; (void)k; (void)t; return SPOOL_STATUS_OK; }
static int release(void *u, const spool_workflow_key *k, uint64_t t) { (void)u; (void)k; (void)t; return SPOOL_STATUS_OK; }
static int audit(void *u, const spool_workflow_key *k, int e, int s) { (void)u; (void)k; (void)e; (void)s; return SPOOL_STATUS_OK; }

int main(void) {
    spool_host_adapter adapter = {0};
    adapter.abi_version = SPOOL_ABI_VERSION;
    adapter.clock_now_ms = clock_now;
    adapter.append_commit = append;
    adapter.reserve_effect = reserve;
    adapter.release_effect = release;
    adapter.audit_event = audit;
    adapter.limits.max_request_bytes = 1024;
    adapter.limits.max_result_bytes = 4096;
    adapter.limits.request_timeout_ms = 1000;
    adapter.limits.lease_timeout_ms = 2000;
    adapter.limits.max_concurrent_io = 4;
    spool_workflow_key key = {7, 8, 9};
    return spool_host_adapter_valid(&adapter) && spool_workflow_key_valid(&key) ? 0 : 1;
}
