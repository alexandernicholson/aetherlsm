/* Pure C11 test verifying include/aether/c_api.h compiles cleanly as C11 and passes E2E */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "aether/c_api.h"

#define CHECK(cond)                                                                          \
    do {                                                                                     \
        if (!(cond)) {                                                                       \
            fprintf(stderr, "C_API CHECK FAILED at %s:%d: %s\n", __FILE__, __LINE__, #cond); \
            abort();                                                                         \
        }                                                                                    \
    } while (0)

typedef struct {
    char buf[64];
    size_t len;
    int called;
} pinned_ctx_t;

static void on_pinned_val(const char* val, size_t len, void* ctx) {
    pinned_ctx_t* c = (pinned_ctx_t*)ctx;
    c->called = 1;
    c->len = len;
    if (len > 0 && len <= sizeof(c->buf)) {
        memcpy(c->buf, val, len);
    }
}

int main(void) {
    const char* db_dir = "/tmp/aether_test_c_api_db";
    const char* str_dir = "/tmp/aether_test_c_api_str";
    const char* s3_dir = "/tmp/aether_test_c_api_s3";
    CHECK(system("rm -rf /tmp/aether_test_c_api_db /tmp/aether_test_c_api_str /tmp/aether_test_c_api_s3") == 0);

    CHECK(strcmp(aether_version_string(), AETHER_VERSION_STRING) == 0);

    aether_local_s3_server_t* srv = aether_local_s3_create(s3_dir, "k", "s", "us-east-1", 1);
    CHECK(srv != NULL);
    char* err = NULL;
    CHECK(aether_local_s3_start(srv, 0, &err) == AETHER_OK);
    CHECK(err == NULL);
    /* Double-start should return AETHER_ALREADY_EXISTS cleanly */
    CHECK(aether_local_s3_start(srv, 0, &err) == AETHER_ALREADY_EXISTS);
    aether_free(err);
    err = NULL;

    char* ep = aether_local_s3_endpoint(srv);
    CHECK(ep != NULL && strlen(ep) > 10 && aether_local_s3_port(srv) > 0);

    aether_options_t* opts = aether_options_create();
    CHECK(opts != NULL);
    aether_options_set_memtable_size_bytes(opts, 256 * 1024);
    aether_options_set_block_cache_bytes(opts, 1024 * 1024);
    aether_options_set_merge_operator(opts, AETHER_MERGE_INT64_ADD, ',');
    aether_options_set_s3(opts, 1, ep, "c-bucket", "c-test/", "us-east-1", "k", "s", 64 * 1024, 1, 4);

    aether_db_t* db = NULL;
    CHECK(aether_db_open(db_dir, opts, &db, &err) == AETHER_OK);
    CHECK(db != NULL && err == NULL);

    /* Binary key with embedded NUL byte + empty value test */
    const char bin_k[5] = {'a', '\0', 'b', 'c', '1'};
    const char bin_v[4] = {'v', '\0', '2', '3'};
    aether_write_options_t wo = aether_write_options_default();
    CHECK(aether_db_put(db, bin_k, sizeof(bin_k), bin_v, sizeof(bin_v), &wo, &err) == AETHER_OK);
    CHECK(aether_db_put(db, "empty_val", 9, "", 0, &wo, &err) == AETHER_OK);

    aether_read_options_t ro = aether_read_options_default();
    char* got = NULL;
    size_t got_len = 0;
    CHECK(aether_db_get(db, bin_k, sizeof(bin_k), &ro, &got, &got_len, &err) == AETHER_OK);
    CHECK(got_len == sizeof(bin_v) && memcmp(got, bin_v, sizeof(bin_v)) == 0);
    aether_free(got);

    /* Zero-DupString pinned get */
    pinned_ctx_t pctx;
    memset(&pctx, 0, sizeof(pctx));
    CHECK(aether_db_get_pinned(db, bin_k, sizeof(bin_k), &ro, on_pinned_val, &pctx, &err) == AETHER_OK);
    CHECK(pctx.called == 1 && pctx.len == sizeof(bin_v) && memcmp(pctx.buf, bin_v, sizeof(bin_v)) == 0);
    CHECK(aether_db_get_pinned(db, "nope", 4, &ro, on_pinned_val, &pctx, &err) == AETHER_NOT_FOUND);
    CHECK(err == NULL);

    /* Merge counter */
    char enc1[8], enc2[8];
    aether_encode_int64(40, enc1);
    aether_encode_int64(2, enc2);
    CHECK(aether_db_merge(db, "cnt", 3, enc1, 8, &wo, &err) == AETHER_OK);
    CHECK(aether_db_merge(db, "cnt", 3, enc2, 8, &wo, &err) == AETHER_OK);
    CHECK(aether_db_get(db, "cnt", 3, &ro, &got, &got_len, &err) == AETHER_OK);
    int64_t decoded = 0;
    CHECK(aether_decode_int64(got, got_len, &decoded) == 1 && decoded == 42);
    aether_free(got);

    /* WriteBatch including Put, Delete, Merge, DeleteRange, and sticky error latch */
    aether_write_batch_t* wb = aether_write_batch_create();
    aether_write_batch_put(wb, "k1", 2, "v1", 2);
    aether_write_batch_put(wb, "k2", 2, "v2", 2);
    aether_write_batch_put(wb, "k3", 2, "v3", 2);
    aether_write_batch_put(wb, "r1", 2, "x", 1);
    aether_write_batch_put(wb, "r2", 2, "y", 1);
    CHECK(aether_write_batch_count(wb) == 5);
    CHECK(aether_db_write(db, wb, &wo, &err) == AETHER_OK);
    aether_write_batch_clear(wb);
    CHECK(aether_write_batch_count(wb) == 0);
    aether_write_batch_delete_range(wb, "r1", 2, "r9", 2);
    CHECK(aether_db_write(db, wb, &wo, &err) == AETHER_OK);
    CHECK(aether_db_get(db, "r1", 2, &ro, &got, &got_len, &err) == AETHER_NOT_FOUND);
    CHECK(aether_db_get(db, "r2", 2, &ro, &got, &got_len, &err) == AETHER_NOT_FOUND);
    /* Sticky error latch check on invalid null slice */
    aether_write_batch_clear(wb);
    aether_write_batch_put(wb, NULL, 5, "v", 1);
    CHECK(aether_db_write(db, wb, &wo, &err) == AETHER_INVALID_ARGUMENT);
    aether_free(err);
    err = NULL;
    aether_write_batch_destroy(wb);

    /* Arena-backed MultiGet (errors == NULL when no key errored) */
    const char* mg_keys[4] = {"k1", "missing", "k3", "empty_val"};
    const size_t mg_lens[4] = {2, 7, 2, 9};
    aether_multi_get_result_t mg = {0};
    CHECK(aether_db_multi_get(db, mg_keys, mg_lens, 4, &ro, &mg, &err) == AETHER_OK);
    CHECK(mg.count == 4 && mg.errors == NULL);
    CHECK(mg.codes[0] == AETHER_OK && mg.value_lens[0] == 2 && memcmp(mg.values[0], "v1", 2) == 0);
    CHECK(mg.codes[1] == AETHER_NOT_FOUND && mg.values[1] == NULL);
    CHECK(mg.codes[2] == AETHER_OK && mg.value_lens[2] == 2 && memcmp(mg.values[2], "v3", 2) == 0);
    CHECK(mg.codes[3] == AETHER_OK && mg.value_lens[3] == 0 && mg.values[3] != NULL);
    aether_multi_get_result_free(&mg);

    /* Iterator distinguishes valid empty value (non-NULL, len=0) vs invalid (NULL) */
    aether_iterator_t* eit = aether_db_new_iterator(db, &ro);
    size_t kl = 99, vl = 99;
    CHECK(aether_iterator_key(eit, &kl) == NULL && kl == 0);
    aether_iterator_seek(eit, "empty_val", 9);
    CHECK(aether_iterator_valid(eit) == 1);
    const char* ev = aether_iterator_value(eit, &vl);
    CHECK(ev != NULL && vl == 0);
    aether_iterator_destroy(eit);

    /* Snapshot + Iterator outliving DB close/destroy test (GC-safety!) */
    aether_snapshot_t* snap = aether_db_get_snapshot(db);
    CHECK(snap != NULL && aether_snapshot_seq(snap) > 0);
    aether_read_options_t snap_ro = aether_read_options_default();
    snap_ro.snapshot_seq = aether_snapshot_seq(snap);
    aether_iterator_t* it = aether_db_new_iterator(db, &snap_ro);
    CHECK(it != NULL);

    CHECK(aether_db_delete_range(db, "k1", 2, "k3", 2, &wo, &err) == AETHER_OK);
    CHECK(aether_db_get(db, "k1", 2, &ro, &got, &got_len, &err) == AETHER_NOT_FOUND);
    CHECK(err == NULL && got == NULL);

    aether_iterator_seek(it, "k1", 2);
    CHECK(aether_iterator_valid(it) == 1);
    const char* kp = aether_iterator_key(it, &kl);
    const char* vp = aether_iterator_value(it, &vl);
    CHECK(kl == 2 && memcmp(kp, "k1", 2) == 0 && vl == 2 && memcmp(vp, "v1", 2) == 0);

    CHECK(aether_db_flush(db, 1, &err) == AETHER_OK);
    aether_metrics_t met = {0};
    CHECK(aether_db_get_metrics(db, &met) == AETHER_OK);
    CHECK(met.total_puts > 0 && met.s3_uploads > 0);

    /* Close idempotency + closed-handle rejection for metrics/put */
    CHECK(aether_db_close(db, &err) == AETHER_OK);
    CHECK(aether_db_close(db, &err) == AETHER_OK);
    CHECK(aether_db_get_metrics(db, &met) == AETHER_INVALID_ARGUMENT);
    CHECK(aether_db_put(db, "x", 1, "y", 1, &wo, &err) == AETHER_INVALID_ARGUMENT);
    aether_free(err);
    err = NULL;

    /* Destroy DB BEFORE iterator & snapshot -> shared_ptr pinning prevents UAF */
    aether_db_destroy(db);
    aether_iterator_next(it);
    CHECK(aether_iterator_valid(it) == 1);
    aether_iterator_destroy(it);
    aether_snapshot_release(snap);

    /* StringAppendMergeOperator test */
    aether_options_t* sopts = aether_options_create();
    aether_options_set_merge_operator(sopts, AETHER_MERGE_STRING_APPEND, '|');
    aether_db_t* sdb = NULL;
    CHECK(aether_db_open(str_dir, sopts, &sdb, &err) == AETHER_OK);
    CHECK(aether_db_put(sdb, "tags", 4, "a", 1, &wo, &err) == AETHER_OK);
    CHECK(aether_db_merge(sdb, "tags", 4, "b", 1, &wo, &err) == AETHER_OK);
    CHECK(aether_db_merge(sdb, "tags", 4, "c", 1, &wo, &err) == AETHER_OK);
    CHECK(aether_db_get(sdb, "tags", 4, &ro, &got, &got_len, &err) == AETHER_OK);
    CHECK(got_len == 5 && memcmp(got, "a|b|c", 5) == 0);
    aether_free(got);
    aether_db_destroy(sdb);
    aether_options_destroy(sopts);

    aether_free(ep);
    aether_options_destroy(opts);
    aether_local_s3_stop(srv);
    aether_local_s3_destroy(srv);
    CHECK(system("rm -rf /tmp/aether_test_c_api_db /tmp/aether_test_c_api_str /tmp/aether_test_c_api_s3") == 0);
    printf("ALL C11 FFI TESTS PASSED!\n");
    return 0;
}
