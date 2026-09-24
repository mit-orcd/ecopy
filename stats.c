/*
 * stats.c
 *
 * SPDX-License-Identifier: MIT
 * Copyright (c) 2026 Michel Erb — see LICENSE.
 */

#define _GNU_SOURCE
#include "stats.h"
#include "config.h"
#include "telemetry.h"
#include "third_party/blake3/blake3.h"

#include <stdio.h>
#include <string.h>
#include <pthread.h>
#include <time.h>
#include <inttypes.h>
#include <stdatomic.h>

static stats_t g_stats;
static speed_sample_t g_speed_ring[SPEED_SLOTS];
static int g_speed_index = 0;
static pthread_mutex_t g_lock = PTHREAD_MUTEX_INITIALIZER;
/*
 * "Current file" is only a progress-display hint, but every worker used to
 * serialize on g_lock (with a PATH_MAX copy inside the critical section) to
 * update one shared string. Each thread now owns a seqlock-guarded slot and
 * the progress reader scans for the first active one. The slot count matches
 * the worker cap so every thread gets an exclusive slot; the header fields
 * (seq/done/total) share one cache line per slot, keeping per-chunk done
 * updates free of false sharing. If more threads than slots ever show up,
 * the seqlock claim below still keeps shared-slot writers consistent.
 */
#define CURRENT_FILE_SLOTS 512
typedef struct {
    _Atomic uint64_t seq; /* odd = write in flight */
    _Atomic uint64_t done;
    uint64_t total;
    int parallel;
    char path[PATH_MAX];
} __attribute__((aligned(64))) cfile_slot_t;
static cfile_slot_t g_cfile_slots[CURRENT_FILE_SLOTS];
static _Atomic int a_cfile_next;
static _Thread_local int tls_cfile_slot = -1;
static struct timespec g_rate_window_ts;
static uint64_t g_rate_window_bytes;
static int g_rate_window_started;
static int g_rate_window_finished;

/*
 * Hot per-chunk counters live outside g_stats as lock-free atomics so that
 * reader/writer threads never serialize on g_lock for every I/O. They are
 * materialized back into a stats_t (via stats_load_hot) only when a snapshot
 * or the final report is taken.
 */
static _Atomic uint64_t a_bytes_copied;
static _Atomic uint64_t a_read_syscalls;
static _Atomic uint64_t a_read_ns;
static _Atomic uint64_t a_write_syscalls;
static _Atomic uint64_t a_write_ns;
static _Atomic uint64_t a_reader_buffer_waits;
static _Atomic uint64_t a_reader_buffer_wait_ns;
static _Atomic uint64_t a_writer_data_waits;
static _Atomic uint64_t a_writer_data_wait_ns;
static _Atomic uint64_t a_ready_queue_peak;
static _Atomic uint64_t a_ready_queue_total;
static _Atomic uint64_t a_ready_queue_samples;
static _Atomic uint64_t a_files_seen;
static _Atomic uint64_t a_files_copied;
static _Atomic uint64_t a_read_direct_opens;
static _Atomic uint64_t a_read_buffered_opens;
static _Atomic uint64_t a_write_direct_opens;
static _Atomic uint64_t a_write_buffered_opens;
static _Atomic uint64_t a_cfr_calls;
static _Atomic uint64_t a_cfr_bytes;
static _Atomic uint64_t a_cfr_syscalls;
static _Atomic uint64_t a_cfr_ns;
static _Atomic uint64_t a_cfr_fallbacks;
static _Atomic uint64_t a_small_bulk_direct;
static _Atomic uint64_t a_small_read_direct;
static _Atomic uint64_t a_large_chunk_buffer_allocs;
static _Atomic uint64_t a_metadata_warnings;
static _Atomic uint64_t a_metadata_errors;
static _Atomic int a_first_payload_seen;
static struct timespec g_first_payload_ts;

static uint64_t hot_load(_Atomic uint64_t *p) {
    return atomic_load_explicit(p, memory_order_relaxed);
}

static void hot_add(_Atomic uint64_t *p, uint64_t v) {
    atomic_fetch_add_explicit(p, v, memory_order_relaxed);
}

/* Copy the lock-free hot counters into a stats_t snapshot. */
static void stats_load_hot(stats_t *s) {
    s->bytes_copied = hot_load(&a_bytes_copied);
    s->read_syscalls = hot_load(&a_read_syscalls);
    s->read_ns = hot_load(&a_read_ns);
    s->write_syscalls = hot_load(&a_write_syscalls);
    s->write_ns = hot_load(&a_write_ns);
    s->reader_buffer_waits = hot_load(&a_reader_buffer_waits);
    s->reader_buffer_wait_ns = hot_load(&a_reader_buffer_wait_ns);
    s->writer_data_waits = hot_load(&a_writer_data_waits);
    s->writer_data_wait_ns = hot_load(&a_writer_data_wait_ns);
    s->ready_queue_peak = hot_load(&a_ready_queue_peak);
    s->ready_queue_total = hot_load(&a_ready_queue_total);
    s->ready_queue_samples = hot_load(&a_ready_queue_samples);
    s->files_seen = hot_load(&a_files_seen);
    s->files_copied = hot_load(&a_files_copied);
    s->read_direct_opens = hot_load(&a_read_direct_opens);
    s->read_buffered_opens = hot_load(&a_read_buffered_opens);
    s->write_direct_opens = hot_load(&a_write_direct_opens);
    s->write_buffered_opens = hot_load(&a_write_buffered_opens);
    s->copy_file_range_calls = hot_load(&a_cfr_calls);
    s->copy_file_range_bytes = hot_load(&a_cfr_bytes);
    s->copy_file_range_syscalls = hot_load(&a_cfr_syscalls);
    s->copy_file_range_ns = hot_load(&a_cfr_ns);
    s->copy_file_range_fallbacks = hot_load(&a_cfr_fallbacks);
    s->small_bulk_direct = hot_load(&a_small_bulk_direct);
    s->small_read_direct = hot_load(&a_small_read_direct);
    s->large_chunk_buffer_allocs = hot_load(&a_large_chunk_buffer_allocs);
    s->metadata_warnings = hot_load(&a_metadata_warnings);
    s->metadata_errors = hot_load(&a_metadata_errors);
}

static double ts_to_sec(const struct timespec *ts) {
    return (double)ts->tv_sec + (double)ts->tv_nsec / 1e9;
}

static double diff_sec(const struct timespec *a, const struct timespec *b) {
    return ts_to_sec(a) - ts_to_sec(b);
}

static uint64_t diff_ns(const struct timespec *a, const struct timespec *b) {
    int64_t sec = (int64_t)a->tv_sec - (int64_t)b->tv_sec;
    int64_t nsec = (int64_t)a->tv_nsec - (int64_t)b->tv_nsec;
    int64_t total = sec * INT64_C(1000000000) + nsec;
    return total > 0 ? (uint64_t)total : 0;
}

double stats_bytes_to_gib(uint64_t bytes) {
    return (double)bytes / (1024.0 * 1024.0 * 1024.0);
}

static void format_bps(uint64_t bps, char *out, size_t out_sz) {
    double value = (double)bps;
    const char *unit = "B/s";
    if (value >= 1024.0) { value /= 1024.0; unit = "KiB/s"; }
    if (value >= 1024.0) { value /= 1024.0; unit = "MiB/s"; }
    if (value >= 1024.0) { value /= 1024.0; unit = "GiB/s"; }
    snprintf(out, out_sz, "%.2f %s", value, unit);
}

static void format_bytes(uint64_t bytes, char *out, size_t out_sz) {
    static const char *units[] = {"B", "KiB", "MiB", "GiB", "TiB", "PiB"};
    double value = (double)bytes;
    size_t unit = 0;
    while (value >= 1024.0 && unit + 1 < sizeof(units) / sizeof(units[0])) {
        value /= 1024.0;
        unit++;
    }
    snprintf(out, out_sz, "%.2f %s", value, units[unit]);
}

void stats_format_rate(uint64_t bytes, double seconds, char *out, size_t out_sz) {
    uint64_t bps = 0;
    if (seconds > 0.0 && bytes > 0) {
        long double value = (long double)bytes / seconds;
        bps = value >= (long double)UINT64_MAX ? UINT64_MAX : (uint64_t)value;
    }
    format_bps(bps, out, out_sz);
}

static void format_latency(uint64_t ns, char *out, size_t out_sz) {
    if (ns < 1000) snprintf(out, out_sz, "%" PRIu64 " ns", ns);
    else if (ns < 1000000) snprintf(out, out_sz, "%.2f us", (double)ns / 1e3);
    else if (ns < UINT64_C(1000000000))
        snprintf(out, out_sz, "%.2f ms", (double)ns / 1e6);
    else snprintf(out, out_sz, "%.2f s", (double)ns / 1e9);
}

void stats_init(void) {
    pthread_mutex_lock(&g_lock);
    memset(&g_stats, 0, sizeof(g_stats));
    memset(g_speed_ring, 0, sizeof(g_speed_ring));
    memset(g_cfile_slots, 0, sizeof(g_cfile_slots));
    atomic_store_explicit(&a_cfile_next, 0, memory_order_relaxed);
    g_speed_index = 0;
    g_rate_window_started = 0;
    g_rate_window_finished = 0;
    g_rate_window_bytes = 0;
    atomic_store_explicit(&a_bytes_copied, 0, memory_order_relaxed);
    atomic_store_explicit(&a_files_seen, 0, memory_order_relaxed);
    atomic_store_explicit(&a_files_copied, 0, memory_order_relaxed);
    atomic_store_explicit(&a_read_direct_opens, 0, memory_order_relaxed);
    atomic_store_explicit(&a_read_buffered_opens, 0, memory_order_relaxed);
    atomic_store_explicit(&a_write_direct_opens, 0, memory_order_relaxed);
    atomic_store_explicit(&a_write_buffered_opens, 0, memory_order_relaxed);
    atomic_store_explicit(&a_cfr_calls, 0, memory_order_relaxed);
    atomic_store_explicit(&a_cfr_bytes, 0, memory_order_relaxed);
    atomic_store_explicit(&a_cfr_syscalls, 0, memory_order_relaxed);
    atomic_store_explicit(&a_cfr_ns, 0, memory_order_relaxed);
    atomic_store_explicit(&a_cfr_fallbacks, 0, memory_order_relaxed);
    atomic_store_explicit(&a_small_bulk_direct, 0, memory_order_relaxed);
    atomic_store_explicit(&a_small_read_direct, 0, memory_order_relaxed);
    atomic_store_explicit(&a_large_chunk_buffer_allocs, 0, memory_order_relaxed);
    atomic_store_explicit(&a_metadata_warnings, 0, memory_order_relaxed);
    atomic_store_explicit(&a_metadata_errors, 0, memory_order_relaxed);
    atomic_store_explicit(&a_read_syscalls, 0, memory_order_relaxed);
    atomic_store_explicit(&a_read_ns, 0, memory_order_relaxed);
    atomic_store_explicit(&a_write_syscalls, 0, memory_order_relaxed);
    atomic_store_explicit(&a_write_ns, 0, memory_order_relaxed);
    atomic_store_explicit(&a_reader_buffer_waits, 0, memory_order_relaxed);
    atomic_store_explicit(&a_reader_buffer_wait_ns, 0, memory_order_relaxed);
    atomic_store_explicit(&a_writer_data_waits, 0, memory_order_relaxed);
    atomic_store_explicit(&a_writer_data_wait_ns, 0, memory_order_relaxed);
    atomic_store_explicit(&a_ready_queue_peak, 0, memory_order_relaxed);
    atomic_store_explicit(&a_ready_queue_total, 0, memory_order_relaxed);
    atomic_store_explicit(&a_ready_queue_samples, 0, memory_order_relaxed);
    atomic_store_explicit(&a_first_payload_seen, 0, memory_order_relaxed);
    clock_gettime(CLOCK_MONOTONIC, &g_stats.start_ts);
    pthread_mutex_unlock(&g_lock);
    telemetry_init();
}

static void note_first_payload(void) {
    /*
     * Fast path: once the timestamp is published (state 2) a single acquire
     * load of a line that stays read-mostly suffices. The previous version
     * ran the CAS unconditionally — a `lock cmpxchg` is a full cacheline
     * RMW even when the comparison fails, so every chunk of every file on
     * every worker hammered this one line.
     */
    if (atomic_load_explicit(&a_first_payload_seen, memory_order_acquire) == 2) {
        return;
    }
    int expected = 0;
    if (atomic_compare_exchange_strong_explicit(&a_first_payload_seen, &expected, 1,
                                                memory_order_acquire,
                                                memory_order_relaxed)) {
        clock_gettime(CLOCK_MONOTONIC, &g_first_payload_ts);
        atomic_store_explicit(&a_first_payload_seen, 2, memory_order_release);
    } else {
        while (atomic_load_explicit(&a_first_payload_seen,
                                    memory_order_acquire) != 2) {
        }
    }
}

void stats_add_bytes(uint64_t bytes) {
    if (bytes > 0) note_first_payload();
    hot_add(&a_bytes_copied, bytes);
}

void stats_add_skipped_bytes(uint64_t bytes) {
    pthread_mutex_lock(&g_lock);
    g_stats.bytes_skipped += bytes;
    pthread_mutex_unlock(&g_lock);
}

void stats_add_planned_copy_bytes(uint64_t bytes) {
    pthread_mutex_lock(&g_lock);
    g_stats.planned_copy_bytes += bytes;
    pthread_mutex_unlock(&g_lock);
}

void stats_set_traversal_done(void) {
    pthread_mutex_lock(&g_lock);
    g_stats.traversal_done = 1;
    clock_gettime(CLOCK_MONOTONIC, &g_stats.traversal_done_ts);
    pthread_mutex_unlock(&g_lock);
}

void stats_set_file_work_drained(void) {
    pthread_mutex_lock(&g_lock);
    g_stats.file_work_drained = 1;
    clock_gettime(CLOCK_MONOTONIC, &g_stats.file_work_drained_ts);
    pthread_mutex_unlock(&g_lock);
}

void stats_set_finalize_done(void) {
    pthread_mutex_lock(&g_lock);
    g_stats.finalize_done = 1;
    clock_gettime(CLOCK_MONOTONIC, &g_stats.finalize_done_ts);
    pthread_mutex_unlock(&g_lock);
}

void stats_set_copy_complete(void) {
    pthread_mutex_lock(&g_lock);
    if (!g_stats.copy_complete) {
        g_stats.copy_complete = 1;
        clock_gettime(CLOCK_MONOTONIC, &g_stats.copy_complete_ts);
    }
    pthread_mutex_unlock(&g_lock);
}

void stats_set_verification_started(void) {
    pthread_mutex_lock(&g_lock);
    if (!g_stats.verification_started) {
        g_stats.verification_started = 1;
        clock_gettime(CLOCK_MONOTONIC, &g_stats.verification_start_ts);
    }
    pthread_mutex_unlock(&g_lock);
}

void stats_set_verification_done(void) {
    pthread_mutex_lock(&g_lock);
    if (!g_stats.verification_done) {
        g_stats.verification_done = 1;
        clock_gettime(CLOCK_MONOTONIC, &g_stats.verification_done_ts);
    }
    pthread_mutex_unlock(&g_lock);
}

void stats_set_shutdown_done(void) {
    pthread_mutex_lock(&g_lock);
    g_stats.shutdown_done = 1;
    clock_gettime(CLOCK_MONOTONIC, &g_stats.shutdown_done_ts);
    pthread_mutex_unlock(&g_lock);
}

/*
 * The per-op syscall counters were bumped on shared cachelines once per
 * read/write call — at GiB/s chunk rates that is thousands of contended
 * atomics per second per counter. Accumulate per thread and fold in every
 * IO_OP_FLUSH_THRESHOLD ops (and at thread exit via the flush below).
 */
#define IO_OP_FLUSH_THRESHOLD 64

static __thread uint64_t tls_read_ops = 0;
static __thread uint64_t tls_write_ops = 0;

/*
 * Per-file open counters get the same TLS treatment: one shared-cacheline
 * RMW per file per counter showed up in the small-file profile. Folded in
 * at IO_OP_FLUSH_THRESHOLD and at thread exit via stats_flush_io_op_counts(),
 * so final totals stay exact.
 */
static __thread uint64_t tls_read_direct_opens = 0;
static __thread uint64_t tls_read_buffered_opens = 0;
static __thread uint64_t tls_write_direct_opens = 0;
static __thread uint64_t tls_write_buffered_opens = 0;

/* files-copied folds in at a lower threshold so the 5 Hz rolling files/s
 * display stays responsive on metadata-heavy runs. */
#define FILES_FLUSH_THRESHOLD 32
static __thread uint64_t tls_files_copied = 0;

/*
 * copy_file_range accounting used to take g_lock twice per call. On a
 * reflink-capable same-filesystem copy every small file is exactly one
 * such call, so 1.28M files meant ~2.5M contended mutex round trips across
 * 32 workers (18% of cycles in futex on the imagenet profile). Same TLS
 * fold as the read/write counters above.
 */
static __thread uint64_t tls_cfr_calls = 0;
static __thread uint64_t tls_cfr_bytes = 0;
static __thread uint64_t tls_cfr_syscalls = 0;
static __thread uint64_t tls_cfr_ns = 0;

/*
 * Verify checkers likewise recorded every object under g_lock (three lock
 * round trips per object, ~1.8M objects on a full tree). Accumulate per
 * thread and fold into g_stats every VERIFY_FLUSH_THRESHOLD objects and at
 * thread exit (verify workers call stats_flush_io_op_counts() before
 * returning). The live progress line lags by at most that many objects per
 * checker; final totals are exact.
 */
#define VERIFY_FLUSH_THRESHOLD 32
typedef struct {
    uint64_t objects, bytes, scope_bytes, blocks;
    uint64_t metadata_objects, data_mismatches, metadata_mismatches;
    uint64_t zero_mismatches, io_failures, failures;
    uint64_t hole_blocks, hole_bytes, ownership_unpreserved, busy_ns;
} verify_tls_t;
static __thread verify_tls_t tls_verify;
static __thread int tls_verify_dirty = 0;

static void verify_tls_flush(void) {
    verify_tls_t v = tls_verify;
    memset(&tls_verify, 0, sizeof(tls_verify));
    tls_verify_dirty = 0;
    pthread_mutex_lock(&g_lock);
    g_stats.verify_objects += v.objects;
    g_stats.verify_bytes += v.bytes;
    g_stats.verify_scope_bytes += v.scope_bytes;
    g_stats.verify_blocks += v.blocks;
    g_stats.verify_metadata_objects += v.metadata_objects;
    g_stats.verify_data_mismatches += v.data_mismatches;
    g_stats.verify_metadata_mismatches += v.metadata_mismatches;
    g_stats.verify_zero_mismatches += v.zero_mismatches;
    g_stats.verify_io_failures += v.io_failures;
    g_stats.verify_failures += v.failures;
    g_stats.verify_hole_blocks += v.hole_blocks;
    g_stats.verify_hole_bytes += v.hole_bytes;
    g_stats.verify_source_reads_avoided += v.hole_blocks;
    g_stats.verify_ownership_unpreserved += v.ownership_unpreserved;
    g_stats.verify_busy_ns += v.busy_ns;
    pthread_mutex_unlock(&g_lock);
}

void stats_record_read_open(int used_direct) {
    if (used_direct) {
        if (++tls_read_direct_opens >= IO_OP_FLUSH_THRESHOLD) {
            hot_add(&a_read_direct_opens, tls_read_direct_opens);
            tls_read_direct_opens = 0;
        }
    } else {
        if (++tls_read_buffered_opens >= IO_OP_FLUSH_THRESHOLD) {
            hot_add(&a_read_buffered_opens, tls_read_buffered_opens);
            tls_read_buffered_opens = 0;
        }
    }
}

void stats_record_write_open(int used_direct) {
    if (used_direct) {
        if (++tls_write_direct_opens >= IO_OP_FLUSH_THRESHOLD) {
            hot_add(&a_write_direct_opens, tls_write_direct_opens);
            tls_write_direct_opens = 0;
        }
    } else {
        if (++tls_write_buffered_opens >= IO_OP_FLUSH_THRESHOLD) {
            hot_add(&a_write_buffered_opens, tls_write_buffered_opens);
            tls_write_buffered_opens = 0;
        }
    }
}

void stats_record_queue_wait_ns(uint64_t ns) { pthread_mutex_lock(&g_lock); g_stats.queue_wait_ns += ns; pthread_mutex_unlock(&g_lock); }

void stats_record_read_op(void) {
    if (++tls_read_ops >= IO_OP_FLUSH_THRESHOLD) {
        hot_add(&a_read_syscalls, tls_read_ops);
        tls_read_ops = 0;
    }
}
void stats_record_write_op(void) {
    if (++tls_write_ops >= IO_OP_FLUSH_THRESHOLD) {
        hot_add(&a_write_syscalls, tls_write_ops);
        tls_write_ops = 0;
    }
}
void stats_flush_io_op_counts(void) {
    if (tls_cfr_calls > 0 || tls_cfr_syscalls > 0) {
        hot_add(&a_cfr_calls, tls_cfr_calls);
        hot_add(&a_cfr_bytes, tls_cfr_bytes);
        hot_add(&a_cfr_syscalls, tls_cfr_syscalls);
        hot_add(&a_cfr_ns, tls_cfr_ns);
        tls_cfr_calls = tls_cfr_bytes = tls_cfr_syscalls = tls_cfr_ns = 0;
    }
    if (tls_verify_dirty) {
        verify_tls_flush();
    }
    if (tls_read_ops > 0) {
        hot_add(&a_read_syscalls, tls_read_ops);
        tls_read_ops = 0;
    }
    if (tls_write_ops > 0) {
        hot_add(&a_write_syscalls, tls_write_ops);
        tls_write_ops = 0;
    }
    if (tls_read_direct_opens > 0) {
        hot_add(&a_read_direct_opens, tls_read_direct_opens);
        tls_read_direct_opens = 0;
    }
    if (tls_read_buffered_opens > 0) {
        hot_add(&a_read_buffered_opens, tls_read_buffered_opens);
        tls_read_buffered_opens = 0;
    }
    if (tls_write_direct_opens > 0) {
        hot_add(&a_write_direct_opens, tls_write_direct_opens);
        tls_write_direct_opens = 0;
    }
    if (tls_write_buffered_opens > 0) {
        hot_add(&a_write_buffered_opens, tls_write_buffered_opens);
        tls_write_buffered_opens = 0;
    }
    if (tls_files_copied > 0) {
        hot_add(&a_files_copied, tls_files_copied);
        tls_files_copied = 0;
    }
}
void stats_record_read_time(uint64_t ns) { hot_add(&a_read_ns, ns); }
void stats_record_write_time(uint64_t ns) { hot_add(&a_write_ns, ns); }
void stats_record_copy_file_range_io(uint64_t ns) {
    tls_cfr_syscalls++;
    tls_cfr_ns += ns;
    if (tls_cfr_syscalls >= IO_OP_FLUSH_THRESHOLD) {
        hot_add(&a_cfr_syscalls, tls_cfr_syscalls);
        hot_add(&a_cfr_ns, tls_cfr_ns);
        tls_cfr_syscalls = tls_cfr_ns = 0;
    }
}
void stats_record_large_chunk_buffer_alloc(void) { hot_add(&a_large_chunk_buffer_allocs, 1); }
void stats_record_reader_buffer_wait_ns(uint64_t ns) { hot_add(&a_reader_buffer_wait_ns, ns); hot_add(&a_reader_buffer_waits, 1); }
void stats_record_writer_data_wait_ns(uint64_t ns) { hot_add(&a_writer_data_wait_ns, ns); hot_add(&a_writer_data_waits, 1); }
void stats_record_ready_queue_depth(uint64_t depth) {
    hot_add(&a_ready_queue_total, depth);
    hot_add(&a_ready_queue_samples, 1);
    uint64_t cur = atomic_load_explicit(&a_ready_queue_peak, memory_order_relaxed);
    while (depth > cur &&
           !atomic_compare_exchange_weak_explicit(&a_ready_queue_peak, &cur, depth,
                                                  memory_order_relaxed, memory_order_relaxed)) {
        /* cur reloaded with the current peak on failure; retry. */
    }
}
void stats_inc_files_seen(void){ hot_add(&a_files_seen, 1); }
void stats_inc_files_copied(void){
    if (++tls_files_copied >= FILES_FLUSH_THRESHOLD) {
        hot_add(&a_files_copied, tls_files_copied);
        tls_files_copied = 0;
    }
} 
void stats_inc_files_skipped(void){ pthread_mutex_lock(&g_lock); g_stats.files_skipped++; pthread_mutex_unlock(&g_lock);} 
void stats_inc_dirs_seen(void){ pthread_mutex_lock(&g_lock); g_stats.dirs_seen++; pthread_mutex_unlock(&g_lock);} 
void stats_inc_dirs_created(void){ pthread_mutex_lock(&g_lock); g_stats.dirs_created++; pthread_mutex_unlock(&g_lock);} 
void stats_inc_symlink_seen(void){ pthread_mutex_lock(&g_lock); g_stats.symlinks_seen++; pthread_mutex_unlock(&g_lock);} 
void stats_inc_symlink_created(void){ pthread_mutex_lock(&g_lock); g_stats.symlinks_created++; pthread_mutex_unlock(&g_lock);} 
void stats_inc_hardlink_seen(void){ pthread_mutex_lock(&g_lock); g_stats.hardlinks_seen++; pthread_mutex_unlock(&g_lock);} 
void stats_inc_hardlink_created(void){ pthread_mutex_lock(&g_lock); g_stats.hardlinks_created++; pthread_mutex_unlock(&g_lock);} 
void stats_add_hardlink_saved(uint64_t bytes){ pthread_mutex_lock(&g_lock); g_stats.hardlink_bytes_saved += bytes; pthread_mutex_unlock(&g_lock);} 
void stats_record_copy_file_range_call(uint64_t bytes) {
    tls_cfr_calls++;
    tls_cfr_bytes += bytes;
    if (tls_cfr_calls >= IO_OP_FLUSH_THRESHOLD) {
        hot_add(&a_cfr_calls, tls_cfr_calls);
        hot_add(&a_cfr_bytes, tls_cfr_bytes);
        tls_cfr_calls = tls_cfr_bytes = 0;
    }
}
void stats_record_copy_file_range_fallback(void) { hot_add(&a_cfr_fallbacks, 1); }
void stats_record_small_bulk_direct(void) { hot_add(&a_small_bulk_direct, 1); }
void stats_record_small_read_direct(void) { hot_add(&a_small_read_direct, 1); }
void stats_inc_metadata_warning(void) { hot_add(&a_metadata_warnings, 1); }
void stats_inc_metadata_error(void) { hot_add(&a_metadata_errors, 1); }
void stats_set_verify_config(int metadata, int data, double percent, uint64_t seed) {
    pthread_mutex_lock(&g_lock);
    g_stats.verify_metadata_enabled = metadata;
    g_stats.verify_data_enabled = data;
    g_stats.verify_requested_percent = percent;
    g_stats.verify_seed = seed;
    pthread_mutex_unlock(&g_lock);
}
void stats_set_verify_runtime(int verify_only, int workers,
                              uint64_t queue_peak, uint64_t active_peak) {
    pthread_mutex_lock(&g_lock);
    if (verify_only >= 0) g_stats.verify_only = verify_only;
    g_stats.verify_workers = workers;
    if (queue_peak > g_stats.verify_queue_peak) {
        g_stats.verify_queue_peak = queue_peak;
    }
    if (active_peak > g_stats.verify_active_peak) {
        g_stats.verify_active_peak = active_peak;
    }
    pthread_mutex_unlock(&g_lock);
}
void stats_add_verify_busy_ns(uint64_t ns) {
    tls_verify.busy_ns += ns;
    tls_verify_dirty = 1;
}
void stats_set_verify_pending_peak(uint64_t pending_peak) {
    pthread_mutex_lock(&g_lock);
    if (pending_peak > g_stats.verify_pending_peak) {
        g_stats.verify_pending_peak = pending_peak;
    }
    pthread_mutex_unlock(&g_lock);
}
void stats_record_verify(uint64_t bytes, uint64_t scope_bytes, uint64_t blocks,
                         int metadata_checked,
                         int data_mismatch, int metadata_mismatch,
                         int expected_zero_mismatch, int io_failure, int failed) {
    verify_tls_t *v = &tls_verify;
    v->objects++;
    v->bytes += bytes;
    v->scope_bytes += scope_bytes;
    v->blocks += blocks;
    if (metadata_checked) v->metadata_objects++;
    if (data_mismatch) v->data_mismatches++;
    if (metadata_mismatch) v->metadata_mismatches++;
    if (expected_zero_mismatch) v->zero_mismatches++;
    if (io_failure) v->io_failures++;
    if (failed) v->failures++;
    tls_verify_dirty = 1;
    if (v->objects >= VERIFY_FLUSH_THRESHOLD) {
        verify_tls_flush();
    }
}
void stats_record_verify_holes(uint64_t blocks, uint64_t bytes) {
    tls_verify.hole_blocks += blocks;
    tls_verify.hole_bytes += bytes;
    tls_verify_dirty = 1;
}
void stats_record_verify_ownership(uint64_t n) {
    tls_verify.ownership_unpreserved += n;
    tls_verify_dirty = 1;
}
void stats_set_remote_drain(uint64_t bytes, uint64_t ns) {
    pthread_mutex_lock(&g_lock);
    g_stats.remote_drain_bytes = bytes;
    g_stats.remote_drain_ns = ns;
    pthread_mutex_unlock(&g_lock);
}
void stats_record_verify_categories(uint64_t metadata, uint64_t data,
                                    uint64_t expected_zero, uint64_t io,
                                    uint64_t malformed, uint64_t ownership) {
    pthread_mutex_lock(&g_lock);
    g_stats.verify_metadata_mismatches += metadata;
    g_stats.verify_data_mismatches += data;
    g_stats.verify_zero_mismatches += expected_zero;
    g_stats.verify_io_failures += io;
    g_stats.verify_malformed_batches += malformed;
    g_stats.verify_ownership_unpreserved += ownership;
    g_stats.verify_failures += metadata + data + expected_zero + io + malformed;
    pthread_mutex_unlock(&g_lock);
}

/*
 * The current-file slots exist only to feed the verbose on-TTY progress
 * line. When the display cannot show them (output redirected, or no -v),
 * skip the per-file seqlock claim and PATH_MAX slot memcpy entirely —
 * they cost ~5% of a small-file run. Default enabled so early files are
 * visible; progress_start() reconciles with the actual display mode.
 */
static _Atomic int g_cfile_display_enabled = 1;

void stats_set_current_file_display(int enabled) {
    atomic_store_explicit(&g_cfile_display_enabled, enabled ? 1 : 0,
                          memory_order_relaxed);
}

static int cfile_slot(void) {
    int s = tls_cfile_slot;
    if (s < 0) {
        s = atomic_fetch_add_explicit(&a_cfile_next, 1, memory_order_relaxed) %
            CURRENT_FILE_SLOTS;
        tls_cfile_slot = s;
    }
    return s;
}

/* Claim slot s for writing (even -> odd seq transition excludes other writers). */
static uint64_t cfile_write_begin(int s) {
    uint64_t seq;
    for (;;) {
        seq = atomic_load_explicit(&g_cfile_slots[s].seq, memory_order_acquire);
        if (seq & 1) {
            continue;
        }
        if (atomic_compare_exchange_weak_explicit(&g_cfile_slots[s].seq, &seq, seq + 1,
                                                  memory_order_acquire,
                                                  memory_order_relaxed)) {
            return seq;
        }
    }
}

static void cfile_write_end(int s, uint64_t seq) {
    atomic_store_explicit(&g_cfile_slots[s].seq, seq + 2, memory_order_release);
}

void stats_set_current_file(const char *path, size_t path_len, uint64_t total, int parallel) {
    if (!atomic_load_explicit(&g_cfile_display_enabled, memory_order_relaxed)) {
        return;
    }
    /* The caller already knows the path length (it built the string), so
     * skip a per-file strlen of the full source path. */
    size_t n = path ? path_len : 0;
    int s = cfile_slot();
    cfile_slot_t *slot = &g_cfile_slots[s];
    if (n >= PATH_MAX) {
        n = PATH_MAX - 1;
    }
    uint64_t seq = cfile_write_begin(s);
    if (n > 0) {
        memcpy(slot->path, path, n);
    }
    slot->path[n] = '\0';
    slot->total = total;
    slot->parallel = parallel;
    atomic_store_explicit(&slot->done, 0, memory_order_relaxed);
    cfile_write_end(s, seq);
}

/*
 * Per-chunk progress for the serial small-file path. The shared
 * a_bytes_copied cacheline ping-ponged between every worker when it was
 * bumped once per chunk, so the global counter is now folded in by the
 * caller through progress_add_small_bytes_batched() (TLS, flushed every
 * 256 KB and at worker exit). What remains here is the thread-exclusive
 * current-file slot bump, which is cheap.
 */
void stats_advance_current_file_slot(uint64_t bytes) {
    if (bytes > 0) note_first_payload();
    /* set_current_file always runs on this thread before any advance. */
    if (tls_cfile_slot >= 0) {
        hot_add(&g_cfile_slots[tls_cfile_slot].done, bytes);
    }
}

void stats_clear_current_file(const char *path) {
    /* The slot only ever holds this thread's current file, so the path match
     * the shared buffer needed is unnecessary here. */
    (void)path;
    if (!atomic_load_explicit(&g_cfile_display_enabled, memory_order_relaxed)) {
        return;
    }
    int s = tls_cfile_slot;
    if (s < 0) {
        return;
    }
    cfile_slot_t *slot = &g_cfile_slots[s];
    uint64_t seq = cfile_write_begin(s);
    slot->path[0] = '\0';
    slot->total = 0;
    slot->parallel = 0;
    atomic_store_explicit(&slot->done, 0, memory_order_relaxed);
    cfile_write_end(s, seq);
}

void stats_record_speed_sample(void) {
    uint64_t bytes_copied = hot_load(&a_bytes_copied);
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    pthread_mutex_lock(&g_lock);
    g_speed_ring[g_speed_index].ts = now;
    g_speed_ring[g_speed_index].bytes_copied = bytes_copied;
    g_speed_ring[g_speed_index].bytes_completed = bytes_copied + g_stats.bytes_skipped;
    g_speed_ring[g_speed_index].files_completed = hot_load(&a_files_copied) + g_stats.files_skipped;
    g_speed_ring[g_speed_index].valid = 1;
    g_speed_index = (g_speed_index + 1) % SPEED_SLOTS;
    if (!g_rate_window_started && bytes_copied > 0) {
        g_rate_window_started = 1;
        g_rate_window_ts = g_first_payload_ts;
        g_rate_window_bytes = 0;
    } else if (g_rate_window_started && !g_rate_window_finished) {
        uint64_t elapsed_ns = diff_ns(&now, &g_rate_window_ts);
        int drained = g_stats.file_work_drained;
        if (elapsed_ns >= UINT64_C(1000000000) || drained) {
            telemetry_note_rate_window(bytes_copied - g_rate_window_bytes,
                                       elapsed_ns);
            g_rate_window_ts = now;
            g_rate_window_bytes = bytes_copied;
            if (drained) g_rate_window_finished = 1;
        }
    }
    pthread_mutex_unlock(&g_lock);
}

double stats_elapsed_sec(void) {
    struct timespec now, start;
    clock_gettime(CLOCK_MONOTONIC, &now);
    pthread_mutex_lock(&g_lock);
    start = g_stats.start_ts;
    pthread_mutex_unlock(&g_lock);
    return ts_to_sec(&now) - ts_to_sec(&start);
}

double stats_rolling_gibs(void) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    pthread_mutex_lock(&g_lock);
    int found = 0;
    double best_age = 0.0;
    uint64_t old_bytes = 0;
    struct timespec old_ts = now;
    for (int i = 0; i < SPEED_SLOTS; i++) {
        if (!g_speed_ring[i].valid) continue;
        double age = diff_sec(&now, &g_speed_ring[i].ts);
        if (age < 0.0 || age > SPEED_WINDOW_SEC) continue;
        if (!found || age > best_age) {
            found = 1; best_age = age; old_bytes = g_speed_ring[i].bytes_copied; old_ts = g_speed_ring[i].ts;
        }
    }
    uint64_t cur_bytes = hot_load(&a_bytes_copied);
    pthread_mutex_unlock(&g_lock);
    if (!found) return 0.0;
    double dt = diff_sec(&now, &old_ts);
    if (dt <= 0.0) return 0.0;
    return stats_bytes_to_gib(cur_bytes - old_bytes) / dt;
}

static double stats_rolling_completed_gibs(void) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    pthread_mutex_lock(&g_lock);
    int found = 0;
    double best_age = 0.0;
    uint64_t old_bytes = 0;
    struct timespec old_ts = now;
    for (int i = 0; i < SPEED_SLOTS; i++) {
        if (!g_speed_ring[i].valid) continue;
        double age = diff_sec(&now, &g_speed_ring[i].ts);
        if (age < 0.0 || age > SPEED_WINDOW_SEC) continue;
        if (!found || age > best_age) {
            found = 1; best_age = age; old_bytes = g_speed_ring[i].bytes_completed; old_ts = g_speed_ring[i].ts;
        }
    }
    uint64_t cur_bytes = hot_load(&a_bytes_copied) + g_stats.bytes_skipped;
    pthread_mutex_unlock(&g_lock);
    if (!found) return 0.0;
    double dt = diff_sec(&now, &old_ts);
    if (dt <= 0.0) return 0.0;
    return stats_bytes_to_gib(cur_bytes - old_bytes) / dt;
}

static double stats_rolling_files_per_sec(void) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    pthread_mutex_lock(&g_lock);
    int found = 0;
    double best_age = 0.0;
    uint64_t old_files = 0;
    struct timespec old_ts = now;
    for (int i = 0; i < SPEED_SLOTS; i++) {
        if (!g_speed_ring[i].valid) continue;
        double age = diff_sec(&now, &g_speed_ring[i].ts);
        if (age < 0.0 || age > SPEED_WINDOW_SEC) continue;
        if (!found || age > best_age) {
            found = 1; best_age = age; old_files = g_speed_ring[i].files_completed; old_ts = g_speed_ring[i].ts;
        }
    }
    uint64_t cur_files = hot_load(&a_files_copied) + g_stats.files_skipped;
    pthread_mutex_unlock(&g_lock);
    if (!found) return 0.0;
    double dt = diff_sec(&now, &old_ts);
    if (dt <= 0.0) return 0.0;
    return (double)(cur_files - old_files) / dt;
}

void stats_get_progress_snapshot(progress_snapshot_t *snap) {
    if (!snap) return;
    uint64_t bytes_copied = hot_load(&a_bytes_copied);
    pthread_mutex_lock(&g_lock);
    snap->bytes_copied = bytes_copied;
    snap->bytes_completed = bytes_copied + g_stats.bytes_skipped;
    snap->files_seen = hot_load(&a_files_seen);
    snap->files_copied = hot_load(&a_files_copied);
    snap->files_skipped = g_stats.files_skipped;
    snap->dirs_seen = g_stats.dirs_seen;
    snap->dirs_created = g_stats.dirs_created;
    snap->planned_copy_bytes = g_stats.planned_copy_bytes;
    snap->traversal_done = g_stats.traversal_done;
    snap->verify_objects = g_stats.verify_objects;
    snap->verify_bytes = g_stats.verify_bytes;
    snap->verify_scope_bytes = g_stats.verify_scope_bytes;
    snap->verify_enabled = g_stats.verify_metadata_enabled ||
                           g_stats.verify_data_enabled;
    snap->verify_only = g_stats.verify_only;
    snap->copy_complete = g_stats.copy_complete;
    pthread_mutex_unlock(&g_lock);
    /* Show the first active worker slot, seqlock-consistently. */
    snap->current_file_done = 0;
    snap->current_file_total = 0;
    snap->current_file_parallel = 0;
    snap->current_file[0] = '\0';
    for (int i = 0; i < CURRENT_FILE_SLOTS; i++) {
        cfile_slot_t *slot = &g_cfile_slots[i];
        if (slot->path[0] == '\0') {
            continue;
        }
        uint64_t seq1 = atomic_load_explicit(&slot->seq, memory_order_acquire);
        if (seq1 & 1) {
            continue;
        }
        size_t len = strnlen(slot->path, PATH_MAX - 1);
        uint64_t total = slot->total;
        int parallel = slot->parallel;
        uint64_t done = hot_load(&slot->done);
        char path[PATH_MAX];
        memcpy(path, slot->path, len + 1);
        uint64_t seq2 = atomic_load_explicit(&slot->seq, memory_order_acquire);
        if (seq1 != seq2) {
            continue;
        }
        memcpy(snap->current_file, path, len + 1);
        snap->current_file_total = total;
        snap->current_file_parallel = parallel;
        snap->current_file_done = done;
        break;
    }
    snap->rolling_gibs = stats_rolling_gibs();
    snap->rolling_completed_gibs = stats_rolling_completed_gibs();
    snap->rolling_files_per_sec = stats_rolling_files_per_sec();
    snap->elapsed_sec = stats_elapsed_sec();
}


void stats_get_final(stats_t *out) {
    if (!out) return;
    /* Fold in this thread's TLS counters too; worker threads already
     * flushed at exit, but the calling thread may carry stragglers. */
    stats_flush_io_op_counts();
    pthread_mutex_lock(&g_lock);
    *out = g_stats;
    pthread_mutex_unlock(&g_lock);
    stats_load_hot(out);
}

void stats_print_final(int verbose) {
    stats_t s;
    stats_flush_io_op_counts();
    pthread_mutex_lock(&g_lock);
    s = g_stats;
    pthread_mutex_unlock(&g_lock);
    stats_load_hot(&s);
    double sec = s.shutdown_done ? ts_to_sec(&s.shutdown_done_ts) - ts_to_sec(&s.start_ts)
                                 : stats_elapsed_sec();
    transfer_class_summary_t classes[TRANSFER_CLASS_COUNT];
    transfer_rate_summary_t rolling;
    char data_rate[32], complete_rate[32], verify_rate[32];
    char logical[32], payload[32];
    double data_sec = s.file_work_drained
                          ? diff_sec(&s.file_work_drained_ts, &s.start_ts) : 0.0;
    double complete_sec = s.copy_complete
                              ? diff_sec(&s.copy_complete_ts, &s.start_ts) : 0.0;
    double verify_wall_sec = s.verification_started && s.verification_done
                                 ? diff_sec(&s.verification_done_ts,
                                            &s.verification_start_ts) : 0.0;
    /* Summed worker service time; parallel checkers can exceed wall. Rates use
     * this so an overlapped (pipelined) verify phase is not diluted by the copy
     * window it hides behind. */
    double verify_busy_sec = (double)s.verify_busy_ns / 1e9;
    /* Pipelined dir copies start verification before copy completes. */
    int verify_overlapped = !s.verify_only && s.verification_started &&
                            s.copy_complete &&
                            diff_sec(&s.verification_start_ts,
                                     &s.copy_complete_ts) < 0.0;
    telemetry_get(classes, &rolling);
    stats_format_rate(s.bytes_copied, data_sec, data_rate, sizeof(data_rate));
    stats_format_rate(s.bytes_copied, complete_sec, complete_rate, sizeof(complete_rate));
    stats_format_rate(s.verify_bytes, verify_busy_sec, verify_rate, sizeof(verify_rate));
    printf("Done.\n");
    if (!s.verify_only) {
        format_bytes(s.planned_copy_bytes, logical, sizeof(logical));
        format_bytes(s.bytes_copied, payload, sizeof(payload));
        printf("\nCopy\n");
    }
    printf("Files seen    : %" PRIu64 "\n", s.files_seen);
    if (!s.verify_only) {
        printf("Files copied  : %" PRIu64 "\n", s.files_copied);
        printf("Files skipped : %" PRIu64 "\n", s.files_skipped);
    }
    printf("Dirs seen     : %" PRIu64 "\n", s.dirs_seen);
    if (!s.verify_only) {
        printf("Dirs created  : %" PRIu64 "\n", s.dirs_created);
        if (s.symlinks_seen > 0) {
            printf("Symlinks      : %" PRIu64 " of %" PRIu64 "\n",
                   s.symlinks_created, s.symlinks_seen);
        }
        if (s.hardlinks_seen > 0) {
            char saved[32];
            format_bytes(s.hardlink_bytes_saved, saved, sizeof(saved));
            printf("Hard links    : %" PRIu64 " linked, %s not duplicated\n",
                   s.hardlinks_created, saved);
        }
        printf("Logical bytes : %" PRIu64 " (%s)\n", s.planned_copy_bytes, logical);
        printf("Payload bytes : %" PRIu64 " (%s)\n", s.bytes_copied, payload);
        if (s.planned_copy_bytes > s.bytes_copied) {
            printf("Sparse savings: %" PRIu64 " bytes (%.2f%%)\n",
                   s.planned_copy_bytes - s.bytes_copied,
                   100.0 * (double)(s.planned_copy_bytes - s.bytes_copied) /
                       (double)s.planned_copy_bytes);
        }
        printf("Copy data elapsed : %.2f s\n", data_sec);
        printf("Copy data rate    : %s\n", data_rate);
        printf("Copied files rate : %.2f files/s\n",
               data_sec > 0.0 ? (double)s.files_copied / data_sec : 0.0);
        printf("Copy complete sec : %.2f s\n", complete_sec);
        printf("Copy complete rate: %s\n", complete_rate);
        if (s.remote_drain_ns > 0) {
            char drain_rate[32];
            double drain_sec = (double)s.remote_drain_ns / 1e9;
            stats_format_rate(s.remote_drain_bytes, drain_sec,
                              drain_rate, sizeof(drain_rate));
            printf("Remote drain rate : %s (server write+fsync service)\n",
                   drain_rate);
            printf("Remote drain busy : %.2f s\n", drain_sec);
        }
        if (s.bytes_skipped > 0) {
            printf("GiB skipped   : %.2f\n", stats_bytes_to_gib(s.bytes_skipped));
        }
    }
    if (s.metadata_warnings > 0) {
        printf("Metadata warnings : %" PRIu64 "\n", s.metadata_warnings);
    }
    if (s.metadata_errors > 0) {
        printf("Metadata errors   : %" PRIu64 "\n", s.metadata_errors);
    }
    if (!s.verify_only) {
        printf("\nTransfer distribution (worker service)\n");
        if (rolling.samples > 0) {
            char min[32], p10[32], p50[32], p90[32], p99[32], max[32];
            format_bps(rolling.min_bps, min, sizeof(min));
            format_bps(rolling.p10_bps, p10, sizeof(p10));
            format_bps(rolling.p50_bps, p50, sizeof(p50));
            format_bps(rolling.p90_bps, p90, sizeof(p90));
            format_bps(rolling.p99_bps, p99, sizeof(p99));
            format_bps(rolling.max_bps, max, sizeof(max));
            printf("1s payload rate (%" PRIu64 " windows): min %s, p10 %s, p50 %s, p90 %s, p99 %s, max %s\n",
                   rolling.samples, min, p10, p50, p90, p99, max);
        }
        for (int i = 0; i < TRANSFER_CLASS_COUNT; i++) {
            transfer_class_summary_t *c = &classes[i];
            if (c->count == 0) continue;
            char service_rate[32], l50[24], l95[24], l99[24];
            char rmin[32], r10[32], r50[32], r90[32], r99[32], rmax[32];
            stats_format_rate(c->payload_bytes, (double)c->service_ns / 1e9,
                              service_rate, sizeof(service_rate));
            format_latency(c->latency_p50_ns, l50, sizeof(l50));
            format_latency(c->latency_p95_ns, l95, sizeof(l95));
            format_latency(c->latency_p99_ns, l99, sizeof(l99));
            printf("%s: files %" PRIu64 ", logical %" PRIu64 ", payload %" PRIu64
                   ", summed-service rate %s\n",
                   telemetry_class_name((transfer_class_t)i), c->count,
                   c->logical_bytes, c->payload_bytes, service_rate);
            printf("  latency p50 %s, p95 %s, p99 %s\n", l50, l95, l99);
            if (c->rate_samples > 0) {
                format_bps(c->rate_min_bps, rmin, sizeof(rmin));
                format_bps(c->rate_p10_bps, r10, sizeof(r10));
                format_bps(c->rate_p50_bps, r50, sizeof(r50));
                format_bps(c->rate_p90_bps, r90, sizeof(r90));
                format_bps(c->rate_p99_bps, r99, sizeof(r99));
                format_bps(c->rate_max_bps, rmax, sizeof(rmax));
                printf("  per-file throughput min %s, p10 %s, p50 %s, p90 %s, p99 %s, max %s\n",
                       rmin, r10, r50, r90, r99, rmax);
            }
        }
    }
    if (s.verify_metadata_enabled || s.verify_data_enabled) {
        double achieved = s.verify_scope_bytes
                              ? 100.0 * (double)s.verify_bytes /
                                    (double)s.verify_scope_bytes
                              : 0.0;
        printf("\nVerification\n");
        printf("Verify objects    : %" PRIu64 "\n", s.verify_objects);
        printf("Verify blocks     : %" PRIu64 "\n", s.verify_blocks);
        char verify_scope[32], verify_sample[32];
        format_bytes(s.verify_scope_bytes, verify_scope, sizeof(verify_scope));
        format_bytes(s.verify_bytes, verify_sample, sizeof(verify_sample));
        printf("Verify scope      : %" PRIu64 " (%s)\n",
               s.verify_scope_bytes, verify_scope);
        printf("Verify sampled    : %" PRIu64 " (%s)\n",
               s.verify_bytes, verify_sample);
        printf("Verify MiB        : %.2f\n",
               (double)s.verify_bytes / (1024.0 * 1024.0));
        printf("Verify coverage   : %.3f%% requested, %.3f%% achieved\n",
               s.verify_requested_percent, achieved);
        printf("Verify seed       : %" PRIu64 "\n", s.verify_seed);
        printf("Verify wall sec   : %.3f\n", verify_wall_sec);
        if (verify_overlapped) {
            printf("  (overlapped copy; wall is not additive with copy time - "
                   "see Total Elapsed)\n");
        }
        printf("Verify busy sec   : %.3f (summed worker service)\n",
               verify_busy_sec);
        printf("Verify object rate: %.2f objects/s (worker-equivalent)\n",
               verify_busy_sec > 0.0
                   ? (double)s.verify_objects / verify_busy_sec
                   : 0.0);
        printf("Verify sample rate: %s (worker-equivalent)\n", verify_rate);
        printf("Verify hash backend: %s\n", blake3_backend());
        printf("Verify readahead  : %s\n",
               s.verify_requested_percent >= 100.0 ? "sequential" : "random");
        if (s.verify_hole_blocks > 0) {
            printf("Verify hole blocks: %" PRIu64 " (%" PRIu64 " bytes)\n",
                   s.verify_hole_blocks, s.verify_hole_bytes);
            printf("Source reads saved: %" PRIu64 "\n",
                   s.verify_source_reads_avoided);
        }
        printf("Verify workers    : %d configured, %" PRIu64 " peak active\n",
               s.verify_workers, s.verify_active_peak);
        if (s.verify_pending_peak > 0) {
            printf("Verify pending peak: %" PRIu64 "\n",
                   s.verify_pending_peak);
        }
        printf("Verify queue peak : %" PRIu64 "\n", s.verify_queue_peak);
        if (s.verify_ownership_unpreserved)
            printf("Ownership not preserved: %" PRIu64 " (uid/gid, unprivileged; not a failure)\n",
                   s.verify_ownership_unpreserved);
        printf("Verify failures   : %" PRIu64 "\n", s.verify_failures);
        if (s.verify_metadata_mismatches)
            printf("  metadata mismatches : %" PRIu64 "\n", s.verify_metadata_mismatches);
        if (s.verify_data_mismatches)
            printf("  data mismatches     : %" PRIu64 "\n", s.verify_data_mismatches);
        if (s.verify_zero_mismatches)
            printf("  hole-zero mismatches: %" PRIu64 "\n", s.verify_zero_mismatches);
        if (s.verify_io_failures)
            printf("  checker I/O failures: %" PRIu64 "\n", s.verify_io_failures);
        if (s.verify_malformed_batches)
            printf("  malformed batches   : %" PRIu64 "\n", s.verify_malformed_batches);
    }
    printf("\nTotal\n");
    printf("Elapsed       : %.2f s\n", sec);

    if (!verbose) {
        return;
    }

    if (!s.verify_only) {
        printf("Bytes copied  : %" PRIu64 "\n", s.bytes_copied);
        printf("Bytes skipped : %" PRIu64 "\n", s.bytes_skipped);
    }
    printf("copy_file_range calls     : %" PRIu64 "\n", s.copy_file_range_calls);
    printf("copy_file_range bytes     : %" PRIu64 "\n", s.copy_file_range_bytes);
    printf("copy_file_range fallbacks : %" PRIu64 "\n", s.copy_file_range_fallbacks);
    printf("Small bulk direct writes  : %" PRIu64 "\n", s.small_bulk_direct);
    printf("Small direct reads        : %" PRIu64 "\n", s.small_read_direct);
    printf("Read opens   direct      : %" PRIu64 "\n", s.read_direct_opens);
    printf("Read opens   buffered    : %" PRIu64 "\n", s.read_buffered_opens);
    printf("Write opens  direct      : %" PRIu64 "\n", s.write_direct_opens);
    printf("Write opens  buffered    : %" PRIu64 "\n", s.write_buffered_opens);
    printf("Queue wait   seconds     : %.3f\n", (double)s.queue_wait_ns / 1e9);
    printf("Read syscalls            : %" PRIu64 "\n", s.read_syscalls);
    printf("Read time    seconds     : %.3f\n", (double)s.read_ns / 1e9);
    printf("Write syscalls           : %" PRIu64 "\n", s.write_syscalls);
    printf("Write time   seconds     : %.3f\n", (double)s.write_ns / 1e9);
    printf("cfr syscalls             : %" PRIu64 "\n", s.copy_file_range_syscalls);
    printf("cfr time     seconds     : %.3f\n", (double)s.copy_file_range_ns / 1e9);
    printf("Large chunk buffer allocs: %" PRIu64 "\n", s.large_chunk_buffer_allocs);
    printf("Reader buf waits        : %" PRIu64 "\n", s.reader_buffer_waits);
    printf("Reader buf wait seconds : %.3f\n", (double)s.reader_buffer_wait_ns / 1e9);
    printf("Writer data waits       : %" PRIu64 "\n", s.writer_data_waits);
    printf("Writer data wait seconds: %.3f\n", (double)s.writer_data_wait_ns / 1e9);
    printf("Ready queue peak        : %" PRIu64 "\n", s.ready_queue_peak);
    printf("Ready queue avg depth   : %.2f\n", s.ready_queue_samples ? (double)s.ready_queue_total / (double)s.ready_queue_samples : 0.0);
    if (s.traversal_done) {
        double traversal_sec = ts_to_sec(&s.traversal_done_ts) - ts_to_sec(&s.start_ts);
        printf("Traversal seen seconds : %.2f\n", traversal_sec);
    }
    if (s.file_work_drained) {
        double drained_sec = ts_to_sec(&s.file_work_drained_ts) - ts_to_sec(&s.start_ts);
        printf("File work drained sec : %.2f\n", drained_sec);
    }
    if (s.file_work_drained && s.finalize_done) {
        double finalize_phase_sec = ts_to_sec(&s.finalize_done_ts) - ts_to_sec(&s.file_work_drained_ts);
        double finalize_done_sec = ts_to_sec(&s.finalize_done_ts) - ts_to_sec(&s.start_ts);
        printf("Finalize dir seconds  : %.2f\n", finalize_phase_sec);
        printf("Finalize done sec     : %.2f\n", finalize_done_sec);
    }
    if (s.finalize_done && s.shutdown_done) {
        double shutdown_tail_sec = ts_to_sec(&s.shutdown_done_ts) - ts_to_sec(&s.finalize_done_ts);
        printf("Shutdown tail seconds : %.2f\n", shutdown_tail_sec);
    }
}

