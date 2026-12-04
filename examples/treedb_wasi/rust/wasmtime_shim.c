/* Typed adapter to Wasmtime's public C API. All filesystem ownership and
 * database request logic reside in the Rust host, not here. */
#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <wasmtime.h>
#include <wasi.h>

extern int32_t tdb_rust_lease_present(void *env);
extern int32_t tdb_rust_sync_directory(void *env, const uint8_t *path, size_t len);

typedef struct tdb_host {
    wasm_engine_t *engine;
    wasmtime_module_t *module;
    wasmtime_linker_t *linker;
    wasmtime_store_t *store;
    wasmtime_context_t *context;
    wasmtime_instance_t instance;
    wasmtime_memory_t memory;
    wasmtime_func_t buffer, capacity, call, error_len;
} tdb_host;

static void message(char *out, size_t cap, const char *text, size_t len) {
    if (!cap) {
        return;
    }
    size_t n = len < cap - 1 ? len : cap - 1;
    if (n) {
        memcpy(out, text, n);
    }
    out[n] = '\0';
}

static bool fail(char *out, size_t cap, const char *text) {
    message(out, cap, text, strlen(text));
    return false;
}

static bool check_runtime(wasmtime_error_t *error, wasm_trap_t *trap,
                          char *out, size_t cap) {
    bool failed = error != NULL || trap != NULL;
    const bool has_error = error != NULL;
    if (has_error) {
        wasm_name_t name;
        wasmtime_error_message(error, &name);
        message(out, cap, name.data, name.size);
        wasm_name_delete(&name);
        wasmtime_error_delete(error);
    }
    if (trap) {
        if (!has_error) {
            wasm_name_t name;
            wasm_trap_message(trap, &name);
            message(out, cap, name.data, name.size);
            wasm_name_delete(&name);
        }
        wasm_trap_delete(trap);
    }
    return !failed;
}

static const uint8_t *caller_slice(wasmtime_caller_t *caller, int32_t ptr, int32_t len) {
    wasmtime_extern_t memory;
    if (ptr < 0 || len <= 0 || len > 4096 ||
        !wasmtime_caller_export_get(caller, "memory", strlen("memory"), &memory)) {
        return NULL;
    }
    const uint8_t *out = NULL;
    if (memory.kind == WASMTIME_EXTERN_MEMORY) {
        wasmtime_context_t *ctx = wasmtime_caller_context(caller);
        size_t memory_len = wasmtime_memory_data_size(ctx, &memory.of.memory);
        if ((size_t)ptr <= memory_len && (size_t)len <= memory_len - (size_t)ptr) {
            out = wasmtime_memory_data(ctx, &memory.of.memory) + ptr;
        }
    }
    wasmtime_extern_delete(&memory);
    return out;
}

static wasm_trap_t *host_lease(void *env, wasmtime_caller_t *caller,
                               const wasmtime_val_t *args, size_t nargs,
                               wasmtime_val_t *results, size_t nresults) {
    (void)caller;
    (void)args;
    if (nargs != 0 || nresults != 1) {
        return wasmtime_trap_new("bad lease ABI", strlen("bad lease ABI"));
    }
    results[0].kind = WASMTIME_I32;
    results[0].of.i32 = tdb_rust_lease_present(env);
    return NULL;
}

static wasm_trap_t *host_sync_dir(void *env, wasmtime_caller_t *caller,
                                  const wasmtime_val_t *args, size_t nargs,
                                  wasmtime_val_t *results, size_t nresults) {
    if (nargs != 2 || nresults != 1) {
        return wasmtime_trap_new("bad sync_dir ABI", strlen("bad sync_dir ABI"));
    }
    int32_t len = args[1].of.i32;
    const uint8_t *path = caller_slice(caller, args[0].of.i32, len);
    results[0].kind = WASMTIME_I32;
    results[0].of.i32 = path ? tdb_rust_sync_directory(env, path, (size_t)len) : -1;
    return NULL;
}

static bool define_host(tdb_host *h, const char *name, wasm_functype_t *type,
                        wasmtime_func_callback_t callback, void *env, char *err, size_t cap) {
    if (!type) {
        return fail(err, cap, "allocate import type");
    }
    wasmtime_error_t *error = wasmtime_linker_define_func(
        h->linker, "treedb_host", strlen("treedb_host"), name, strlen(name),
        type, callback, env, NULL);
    wasm_functype_delete(type);
    return check_runtime(error, NULL, err, cap);
}

static bool get_export(tdb_host *h, const char *name, wasmtime_extern_kind_t kind,
                       void *out, char *err, size_t cap) {
    wasmtime_extern_t actual;
    if (!wasmtime_instance_export_get(h->context, &h->instance, name, strlen(name), &actual)) {
        if (cap) {
            snprintf(err, cap, "missing Wasm export: %s", name);
        }
        return false;
    }
    bool match = actual.kind == kind;
    if (match) {
        if (kind == WASMTIME_EXTERN_MEMORY) {
            *(wasmtime_memory_t *)out = actual.of.memory;
        } else {
            *(wasmtime_func_t *)out = actual.of.func;
        }
    }
    wasmtime_extern_delete(&actual);
    if (!match && cap) {
        snprintf(err, cap, "incorrect kind of Wasm export: %s", name);
    }
    return match;
}

void tdb_host_free(tdb_host *h) {
    if (!h) return;
    if (h->store) wasmtime_store_delete(h->store);
    if (h->linker) wasmtime_linker_delete(h->linker);
    if (h->module) wasmtime_module_delete(h->module);
    if (h->engine) wasm_engine_delete(h->engine);
    free(h);
}

tdb_host *tdb_host_new(const char *preopened_root, const uint8_t *wasm, size_t wasm_len,
                       void *env, char *err, size_t err_cap) {
    tdb_host *h = calloc(1, sizeof(*h));
    if (!h) {
        fail(err, err_cap, "allocate Wasmtime session");
        return NULL;
    }
    wasm_config_t *config = wasm_config_new();
    if (!config) {
        fail(err, err_cap, "create Wasmtime engine configuration");
        goto bad;
    }
    // The Go reactor is large. Avoid one compiler arena per host CPU at
    // startup, keeping first load bounded on constrained dev/CI machines.
    wasmtime_config_parallel_compilation_set(config, false);
    wasmtime_config_cranelift_opt_level_set(config, WASMTIME_OPT_LEVEL_NONE);
    h->engine = wasm_engine_new_with_config(config); /* takes config ownership */
    if (!h->engine) {
        fail(err, err_cap, "create Wasmtime engine");
        goto bad;
    }
    h->linker = wasmtime_linker_new(h->engine);
    h->store = wasmtime_store_new(h->engine, NULL, NULL);
    if (!h->linker || !h->store) {
        fail(err, err_cap, "create Wasmtime linker/store");
        goto bad;
    }
    h->context = wasmtime_store_context(h->store);
    wasmtime_store_limiter(h->store, 1024LL * 1024 * 1024, -1, 128, 128, 2);
    if (!check_runtime(wasmtime_module_new(h->engine, wasm, wasm_len, &h->module), NULL, err, err_cap)) goto bad;
    if (!check_runtime(wasmtime_linker_define_wasi(h->linker), NULL, err, err_cap)) goto bad;

    wasi_config_t *wasi = wasi_config_new();
    if (!wasi) {
        fail(err, err_cap, "create WASI context");
        goto bad;
    }
    wasi_config_inherit_stderr(wasi); /* Runtime diagnostics only. No ambient env/network. */
    if (!wasi_config_preopen_dir(wasi, preopened_root, "/",
                               WASMTIME_WASI_DIR_PERMS_READ | WASMTIME_WASI_DIR_PERMS_WRITE,
                               WASMTIME_WASI_FILE_PERMS_READ | WASMTIME_WASI_FILE_PERMS_WRITE)) {
        wasi_config_delete(wasi);
        fail(err, err_cap, "could not preopen the leased directory");
        goto bad;
    }
    if (!check_runtime(wasmtime_context_set_wasi(h->context, wasi), NULL, err, err_cap)) goto bad;
    if (!define_host(h, "lease_present", wasm_functype_new_0_1(wasm_valtype_new_i32()),
                     host_lease, env, err, err_cap)) goto bad;
    if (!define_host(h, "sync_dir", wasm_functype_new_2_1(wasm_valtype_new_i32(),
                     wasm_valtype_new_i32(), wasm_valtype_new_i32()), host_sync_dir, env, err, err_cap)) goto bad;
    wasm_trap_t *trap = NULL;
    wasmtime_error_t *error = wasmtime_linker_instantiate(h->linker, h->context, h->module, &h->instance, &trap);
    if (!check_runtime(error, trap, err, err_cap)) goto bad;

    wasmtime_func_t initialize;
    if (!get_export(h, "_initialize", WASMTIME_EXTERN_FUNC, &initialize, err, err_cap) ||
        !get_export(h, "memory", WASMTIME_EXTERN_MEMORY, &h->memory, err, err_cap) ||
        !get_export(h, "treedb_buffer", WASMTIME_EXTERN_FUNC, &h->buffer, err, err_cap) ||
        !get_export(h, "treedb_capacity", WASMTIME_EXTERN_FUNC, &h->capacity, err, err_cap) ||
        !get_export(h, "treedb_call", WASMTIME_EXTERN_FUNC, &h->call, err, err_cap) ||
        !get_export(h, "treedb_error_len", WASMTIME_EXTERN_FUNC, &h->error_len, err, err_cap)) goto bad;
    trap = NULL;
    error = wasmtime_func_call(h->context, &initialize, NULL, 0, NULL, 0, &trap);
    if (!check_runtime(error, trap, err, err_cap)) goto bad;
    return h;
bad:
    tdb_host_free(h);
    return NULL;
}

static bool call_i32(tdb_host *h, const wasmtime_func_t *fn, const wasmtime_val_t *args,
                     size_t nargs, int32_t *value, char *err, size_t err_cap) {
    wasmtime_val_t result;
    wasm_trap_t *trap = NULL;
    wasmtime_error_t *error = wasmtime_func_call(h->context, fn, args, nargs, &result, 1, &trap);
    if (!check_runtime(error, trap, err, err_cap)) return false;
    if (result.kind != WASMTIME_I32) {
        wasmtime_val_unroot(&result);
        return fail(err, err_cap, "non-i32 result in TreeDB guest ABI");
    }
    *value = result.of.i32;
    return true;
}

static uint8_t *guest_buffer(tdb_host *h, int32_t offset, size_t len) {
    size_t total = wasmtime_memory_data_size(h->context, &h->memory);
    if (offset < 0 || (size_t)offset > total || len > total - (size_t)offset) return NULL;
    return wasmtime_memory_data(h->context, &h->memory) + offset;
}

/* 0=bytes returned, 1=not found, -1=runtime/ABI failure, -2=guest error. */
int tdb_host_request(tdb_host *h, int32_t op, const uint8_t *input, size_t input_len,
                     uint8_t *out, size_t out_cap, size_t *out_len, char *err, size_t err_cap) {
    int32_t offset, guest_cap, count;
    if (!h || !out_len) return -1;
    *out_len = 0;
    if (!call_i32(h, &h->buffer, NULL, 0, &offset, err, err_cap) ||
        !call_i32(h, &h->capacity, NULL, 0, &guest_cap, err, err_cap)) return -1;
    if (guest_cap < 0 || input_len > (size_t)guest_cap || input_len > INT32_MAX) {
        fail(err, err_cap, "request exceeds guest buffer");
        return -1;
    }
    uint8_t *guest = guest_buffer(h, offset, input_len);
    if (!guest) {
        fail(err, err_cap, "invalid guest input memory");
        return -1;
    }
    if (input_len) memcpy(guest, input, input_len);
    wasmtime_val_t args[2] = {
        {.kind = WASMTIME_I32, .of.i32 = op}, {.kind = WASMTIME_I32, .of.i32 = (int32_t)input_len},
    };
    if (!call_i32(h, &h->call, args, 2, &count, err, err_cap)) return -1;
    if (count == -1) return 1;
    if (count == -2) {
        if (!call_i32(h, &h->error_len, NULL, 0, &count, err, err_cap)) return -1;
        if (count < 0 || count > guest_cap) {
            fail(err, err_cap, "invalid guest error length");
            return -1;
        }
        guest = guest_buffer(h, offset, (size_t)count);
        if (!guest) {
            fail(err, err_cap, "invalid guest error memory");
            return -1;
        }
        message(err, err_cap, (const char *)guest, (size_t)count);
        return -2;
    }
    if (count < 0 || count > guest_cap || (size_t)count > out_cap) {
        fail(err, err_cap, "result exceeds the guest or Rust response capacity");
        return -1;
    }
    guest = guest_buffer(h, offset, (size_t)count); /* Wasm may grow memory during the call. */
    if (!guest) {
        fail(err, err_cap, "invalid guest response memory");
        return -1;
    }
    if (count) memcpy(out, guest, (size_t)count);
    *out_len = (size_t)count;
    return 0;
}
