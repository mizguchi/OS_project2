#define _DEFAULT_SOURCE

#include <errno.h>
#include <pthread.h>
#include <semaphore.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

/* Course registration Reader/Writer experiment.
 * Unsafe mode intentionally contains data races for demonstration.
 */

typedef enum { MODE_UNSAFE, MODE_SAFE } SyncMode;

static void die_pthread(int error, const char *what) {
    if (error == 0) {
        return;
    }
    errno = error;
    perror(what);
    exit(EXIT_FAILURE);
}

static void forced_pause(unsigned seed) {
    struct timespec delay;
    delay.tv_sec = 0;
    delay.tv_nsec = (long)(200000 + (seed % 7) * 100000); /* 0.2-0.8 ms */
    nanosleep(&delay, NULL);
}

/* ------------------------------------------------------------------------- */
/* Reader / Writer experiment                                                */

enum {
    RW_COURSES = 3,
    RW_WRITERS = 6,
    RW_READERS = 4,
    RW_ATTEMPTS_PER_WRITER = 24
};

typedef struct {
    const char *name;
    int capacity;
    int enrolled;
    unsigned version;
    uint64_t checksum;
    pthread_rwlock_t lock;
} Course;

typedef struct {
    Course courses[RW_COURSES];
    int initial_enrolled[RW_COURSES];
    int writer_success[RW_WRITERS][RW_COURSES];
    long inconsistent_snapshots;
    pthread_mutex_t stats_mutex;
    pthread_barrier_t start;
    atomic_int writers_finished;
    SyncMode mode;
} CatalogExperiment;

typedef struct {
    CatalogExperiment *experiment;
    int worker_id;
} RwThreadArg;

static uint64_t course_checksum(int capacity, int enrolled, unsigned version) {
    return ((uint64_t)(unsigned)capacity * UINT64_C(1000003)) ^
           ((uint64_t)(unsigned)enrolled * UINT64_C(9176)) ^
           ((uint64_t)version * UINT64_C(65537));
}

static void wait_at_barrier(pthread_barrier_t *barrier) {
    int result = pthread_barrier_wait(barrier);
    if (result != 0 && result != PTHREAD_BARRIER_SERIAL_THREAD) {
        die_pthread(result, "pthread_barrier_wait");
    }
}

static bool safe_enroll(Course *course) {
    die_pthread(pthread_rwlock_wrlock(&course->lock), "pthread_rwlock_wrlock");
    bool accepted = false;
    if (course->enrolled < course->capacity) {
        course->enrolled++;
        course->version++;
        course->checksum = course_checksum(course->capacity, course->enrolled,
                                           course->version);
        accepted = true;
    }
    die_pthread(pthread_rwlock_unlock(&course->lock), "pthread_rwlock_unlock");
    return accepted;
}

static bool unsafe_enroll(Course *course, unsigned seed) {
    /* Intentionally split one logical transaction into unsynchronized steps. */
    int observed_enrolled = course->enrolled;
    unsigned observed_version = course->version;
    forced_pause(seed);
    if (observed_enrolled >= course->capacity) {
        return false;
    }

    course->enrolled = observed_enrolled + 1;
    forced_pause(seed + 1U);
    course->version = observed_version + 1U;
    forced_pause(seed + 2U);
    course->checksum = course_checksum(course->capacity, course->enrolled,
                                       course->version);
    return true;
}

static void *rw_writer(void *opaque) {
    RwThreadArg *argument = opaque;
    CatalogExperiment *experiment = argument->experiment;
    int writer = argument->worker_id;
    wait_at_barrier(&experiment->start);

    for (int attempt = 0; attempt < RW_ATTEMPTS_PER_WRITER; ++attempt) {
        int course_id = (attempt + writer) % RW_COURSES;
        bool accepted = experiment->mode == MODE_SAFE
                            ? safe_enroll(&experiment->courses[course_id])
                            : unsafe_enroll(&experiment->courses[course_id],
                                            (unsigned)(writer * 131 + attempt * 19));
        if (accepted) {
            /* Each writer owns its row, so this accounting needs no lock. */
            experiment->writer_success[writer][course_id]++;
        }
        forced_pause((unsigned)(writer * 31 + attempt));
    }
    atomic_fetch_add(&experiment->writers_finished, 1);
    return NULL;
}

static bool read_one_course(CatalogExperiment *experiment, int course_id,
                            unsigned seed) {
    Course *course = &experiment->courses[course_id];
    int capacity;
    int enrolled;
    unsigned version;
    uint64_t checksum;

    if (experiment->mode == MODE_SAFE) {
        die_pthread(pthread_rwlock_rdlock(&course->lock), "pthread_rwlock_rdlock");
        capacity = course->capacity;
        enrolled = course->enrolled;
        version = course->version;
        checksum = course->checksum;
        die_pthread(pthread_rwlock_unlock(&course->lock), "pthread_rwlock_unlock");
    } else {
        enrolled = course->enrolled;
        forced_pause(seed);
        version = course->version;
        forced_pause(seed + 1U);
        capacity = course->capacity;
        checksum = course->checksum;
    }

    return enrolled < 0 || enrolled > capacity ||
           checksum != course_checksum(capacity, enrolled, version);
}

static void *rw_reader(void *opaque) {
    RwThreadArg *argument = opaque;
    CatalogExperiment *experiment = argument->experiment;
    int reader = argument->worker_id;
    long local_inconsistencies = 0;
    int final_passes = 0;
    unsigned iteration = 0;
    wait_at_barrier(&experiment->start);

    while (atomic_load(&experiment->writers_finished) < RW_WRITERS ||
           final_passes < 20) {
        for (int course = 0; course < RW_COURSES; ++course) {
            if (read_one_course(experiment, course,
                                (unsigned)(reader * 173 + iteration + course))) {
                local_inconsistencies++;
            }
        }
        if (atomic_load(&experiment->writers_finished) == RW_WRITERS) {
            final_passes++;
        }
        iteration++;
        forced_pause((unsigned)(reader + iteration));
    }

    die_pthread(pthread_mutex_lock(&experiment->stats_mutex), "pthread_mutex_lock");
    experiment->inconsistent_snapshots += local_inconsistencies;
    die_pthread(pthread_mutex_unlock(&experiment->stats_mutex), "pthread_mutex_unlock");
    return NULL;
}

static void run_reader_writer(SyncMode mode) {
    CatalogExperiment experiment;
    memset(&experiment, 0, sizeof(experiment));
    experiment.mode = mode;
    atomic_init(&experiment.writers_finished, 0);

    const char *names[RW_COURSES] = {"Operating Systems", "Networks", "Databases"};
    const int capacities[RW_COURSES] = {12, 10, 8};
    const int initial[RW_COURSES] = {6, 5, 4};
    for (int i = 0; i < RW_COURSES; ++i) {
        experiment.courses[i].name = names[i];
        experiment.courses[i].capacity = capacities[i];
        experiment.courses[i].enrolled = initial[i];
        experiment.courses[i].version = 0;
        experiment.courses[i].checksum = course_checksum(capacities[i], initial[i], 0);
        experiment.initial_enrolled[i] = initial[i];
        die_pthread(pthread_rwlock_init(&experiment.courses[i].lock, NULL),
                    "pthread_rwlock_init");
    }
    die_pthread(pthread_mutex_init(&experiment.stats_mutex, NULL), "pthread_mutex_init");
    die_pthread(pthread_barrier_init(&experiment.start, NULL, RW_WRITERS + RW_READERS),
                "pthread_barrier_init");

    pthread_t writers[RW_WRITERS];
    pthread_t readers[RW_READERS];
    RwThreadArg writer_args[RW_WRITERS];
    RwThreadArg reader_args[RW_READERS];
    for (int i = 0; i < RW_READERS; ++i) {
        reader_args[i] = (RwThreadArg){.experiment = &experiment, .worker_id = i};
        die_pthread(pthread_create(&readers[i], NULL, rw_reader, &reader_args[i]),
                    "pthread_create");
    }
    for (int i = 0; i < RW_WRITERS; ++i) {
        writer_args[i] = (RwThreadArg){.experiment = &experiment, .worker_id = i};
        die_pthread(pthread_create(&writers[i], NULL, rw_writer, &writer_args[i]),
                    "pthread_create");
    }
    for (int i = 0; i < RW_WRITERS; ++i) {
        die_pthread(pthread_join(writers[i], NULL), "pthread_join");
    }
    for (int i = 0; i < RW_READERS; ++i) {
        die_pthread(pthread_join(readers[i], NULL), "pthread_join");
    }

    int total_mismatches = 0;
    int total_confirmed = 0;
    printf("\n[Reader/Writer - %s]\n", mode == MODE_SAFE ? "SAFE" : "UNSAFE");
    for (int course = 0; course < RW_COURSES; ++course) {
        int confirmed = 0;
        for (int writer = 0; writer < RW_WRITERS; ++writer) {
            confirmed += experiment.writer_success[writer][course];
        }
        int expected = experiment.initial_enrolled[course] + confirmed;
        int actual = experiment.courses[course].enrolled;
        int mismatch = expected - actual;
        if (mismatch < 0) {
            mismatch = -mismatch;
        }
        total_mismatches += mismatch;
        total_confirmed += confirmed;
        printf("  %-18s capacity=%2d initial=%2d confirmed=%2d final=%2d expected=%2d\n",
               experiment.courses[course].name,
               experiment.courses[course].capacity,
               experiment.initial_enrolled[course], confirmed, actual, expected);
    }
    bool race_detected = total_mismatches != 0 || experiment.inconsistent_snapshots != 0;
    printf("  confirmed enrollments    : %d\n", total_confirmed);
    printf("  state/accounting mismatch: %d\n", total_mismatches);
    printf("  inconsistent snapshots   : %ld\n", experiment.inconsistent_snapshots);
    printf("  race condition detected  : %s\n", race_detected ? "YES" : "NO");

    pthread_barrier_destroy(&experiment.start);
    pthread_mutex_destroy(&experiment.stats_mutex);
    for (int i = 0; i < RW_COURSES; ++i) {
        pthread_rwlock_destroy(&experiment.courses[i].lock);
    }
}

/* ------------------------------------------------------------------------- */


static void print_usage(const char *program) {
    printf("Usage: %s --mode unsafe|safe\n", program);
}

int main(int argc, char **argv) {
    if (argc == 2 && (strcmp(argv[1], "--help") == 0 ||
                      strcmp(argv[1], "-h") == 0)) {
        print_usage(argv[0]);
        return EXIT_SUCCESS;
    }
    if (argc != 3 || strcmp(argv[1], "--mode") != 0) {
        print_usage(argv[0]);
        return EXIT_FAILURE;
    }

    SyncMode mode;
    if (strcmp(argv[2], "unsafe") == 0) {
        mode = MODE_UNSAFE;
    } else if (strcmp(argv[2], "safe") == 0) {
        mode = MODE_SAFE;
    } else {
        fprintf(stderr, "Unknown mode: %s\n", argv[2]);
        print_usage(argv[0]);
        return EXIT_FAILURE;
    }

    printf("Course Registration - Reader/Writer\n");
    printf("================================================\n");
    run_reader_writer(mode);
    return EXIT_SUCCESS;
}
