/*
 * types.h
 *
 * SPDX-License-Identifier: MIT
 * Copyright (c) 2026 Michel Erb — see LICENSE.
 */

#ifndef TYPES_H
#define TYPES_H

#include <stdint.h>
#include <limits.h>
#include <pthread.h>
#include <stdatomic.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>

#include "path_utils.h"

typedef struct dir_handle {
    char src[PATH_MAX];
    char dst[PATH_MAX];
    int src_fd;
    int dst_fd;
    mode_t src_mode;       /* source directory mode; used by remote lazy mkdir */
    unsigned int refs;
    pthread_mutex_t lock;
    /* Destination filesystem takes O_DIRECT small-file bulk writes well
     * (local block fs): 0 unknown, 1 yes, -1 no. Probed lazily by workers. */
    _Atomic int dst_direct_ok;
    /* Same for O_DIRECT small-file reads from the source filesystem. */
    _Atomic int src_direct_ok;
} dir_handle_t;

typedef struct {
    uint64_t files_seen;
    uint64_t files_copied;
    uint64_t files_skipped;
    uint64_t dirs_seen;
    uint64_t dirs_created;
    uint64_t bytes_copied;
    uint64_t bytes_skipped;
    uint64_t symlinks_seen;
    uint64_t symlinks_created;
    uint64_t hardlinks_seen;
    uint64_t hardlinks_created;
    uint64_t hardlink_bytes_saved;
    uint64_t copy_file_range_calls;
    uint64_t copy_file_range_bytes;
    uint64_t copy_file_range_fallbacks;
    uint64_t small_bulk_direct;   /* small files whose aligned bulk was written O_DIRECT */
    uint64_t small_read_direct;   /* small files read O_DIRECT in full (no page cache) */
    uint64_t planned_copy_bytes;
    uint64_t read_direct_opens;
    uint64_t read_buffered_opens;
    uint64_t write_direct_opens;
    uint64_t write_buffered_opens;
    uint64_t queue_wait_ns;
    uint64_t read_syscalls;
    uint64_t read_ns;
    uint64_t write_syscalls;
    uint64_t write_ns;
    uint64_t copy_file_range_syscalls;
    uint64_t copy_file_range_ns;
    uint64_t large_chunk_buffer_allocs;
    uint64_t reader_buffer_wait_ns;
    uint64_t reader_buffer_waits;
    uint64_t writer_data_wait_ns;
    uint64_t writer_data_waits;
    uint64_t ready_queue_peak;
    uint64_t ready_queue_samples;
    uint64_t ready_queue_total;
    uint64_t metadata_warnings;
    uint64_t metadata_errors;
    uint64_t verify_objects;
    uint64_t verify_blocks;
    uint64_t verify_bytes;
    uint64_t verify_scope_bytes;
    uint64_t verify_hole_blocks;
    uint64_t verify_hole_bytes;
    uint64_t verify_source_reads_avoided;
    uint64_t verify_metadata_objects;
    uint64_t verify_data_mismatches;
    uint64_t verify_metadata_mismatches;
    uint64_t verify_zero_mismatches;
    uint64_t verify_io_failures;
    uint64_t verify_malformed_batches;
    uint64_t verify_ownership_unpreserved;
    uint64_t remote_drain_bytes;
    uint64_t remote_drain_ns;
    uint64_t verify_failures;
    uint64_t verify_pending_peak;
    uint64_t verify_queue_peak;
    uint64_t verify_active_peak;
    uint64_t verify_busy_ns; /* summed worker service time across checkers */
    int verify_workers;
    int verify_only;
    int verify_metadata_enabled;
    int verify_data_enabled;
    double verify_requested_percent;
    uint64_t verify_seed;
    int traversal_done;
    int file_work_drained;
    int finalize_done;
    int copy_complete;
    int verification_started;
    int verification_done;
    int shutdown_done;
    struct timespec start_ts;
    struct timespec traversal_done_ts;
    struct timespec file_work_drained_ts;
    struct timespec finalize_done_ts;
    struct timespec copy_complete_ts;
    struct timespec verification_start_ts;
    struct timespec verification_done_ts;
    struct timespec shutdown_done_ts;
} stats_t;

typedef struct {
    struct timespec ts;
    uint64_t bytes_copied;
    uint64_t bytes_completed;
    uint64_t files_completed;
    int valid;
} speed_sample_t;

typedef struct file_task {
    char *src;
    char *dst;
    char *name;
    dir_handle_t *dir;
    struct stat src_st;
    /*
     * Dispatch ordering key for the scheduler max-heaps. With size priority on
     * it is the allocated-bytes weight (biggest data first); with it off it is
     * (UINT64_MAX - enqueue seq) so the same max-heap yields FIFO order.
     */
    uint64_t sched_key;
    size_t data_cap;        /* usable bytes in the flexible tail */
    uint32_t src_len;       /* strlen of the src path, known at fill time */
    unsigned char sparse;   /* takes the hole-skipping path (decided at enqueue) */
    struct file_task *next; /* freelist link only (queues are heaps) */
    /*
     * Exact-length src/dst/name strings, one allocation. The previous three
     * PATH_MAX arrays cost ~12 KiB per queued file; with the default
     * 262144-entry queue cap that pinned ~3.2 GiB for the whole run.
     */
    char data[];
} file_task_t;

typedef struct {
    uint64_t bytes_copied;
    uint64_t bytes_completed;
    uint64_t files_seen;
    uint64_t files_copied;
    uint64_t files_skipped;
    uint64_t dirs_seen;
    uint64_t dirs_created;
    uint64_t planned_copy_bytes;
    int traversal_done;
    uint64_t current_file_done;
    uint64_t current_file_total;
    int current_file_parallel;
    char current_file[PATH_MAX];
    double rolling_gibs;
    double rolling_completed_gibs;
    double rolling_files_per_sec;
    double elapsed_sec;
    uint64_t verify_objects;
    uint64_t verify_bytes;
    uint64_t verify_scope_bytes;
    int verify_enabled;
    int verify_only;
    int copy_complete;
} progress_snapshot_t;

#endif
