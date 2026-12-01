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

/* Course registration Producer/Consumer experiment.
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
/* Producer / Consumer experiment                                            */

enum {
    PC_PRODUCERS = 5,
    PC_CONSUMERS = 3,
    PC_REQUESTS_PER_PRODUCER = 30,
    PC_TOTAL_REQUESTS = PC_PRODUCERS * PC_REQUESTS_PER_PRODUCER,
    PC_QUEUE_CAPACITY = 8
};

typedef struct {
    int id;
    int student_id;
    int course_id;
} RegistrationRequest;

typedef struct {
    RegistrationRequest slots[PC_QUEUE_CAPACITY];
    int occupied[PC_QUEUE_CAPACITY];
    int head;
    int tail;

    sem_t empty_slots;
    sem_t filled_slots;
    pthread_mutex_t queue_mutex;

    pthread_mutex_t stats_mutex;
    int seen[PC_TOTAL_REQUESTS];
    int processed;
    int overwrite_collisions;

    pthread_barrier_t producer_start;
    atomic_int producers_finished;
    SyncMode mode;
} RequestQueueExperiment;

typedef struct {
    RequestQueueExperiment *experiment;
    int worker_id;
} PcThreadArg;

static void sem_wait_checked(sem_t *semaphore) {
    while (sem_wait(semaphore) == -1) {
        if (errno != EINTR) {
            perror("sem_wait");
            exit(EXIT_FAILURE);
        }
    }
}

static void safe_enqueue(RequestQueueExperiment *experiment,
                         RegistrationRequest request) {
    sem_wait_checked(&experiment->empty_slots);
    die_pthread(pthread_mutex_lock(&experiment->queue_mutex), "pthread_mutex_lock");

    int slot = experiment->tail;
    experiment->slots[slot] = request;
    experiment->occupied[slot] = 1;
    experiment->tail = (slot + 1) % PC_QUEUE_CAPACITY;

    die_pthread(pthread_mutex_unlock(&experiment->queue_mutex), "pthread_mutex_unlock");
    if (sem_post(&experiment->filled_slots) == -1) {
        perror("sem_post");
        exit(EXIT_FAILURE);
    }
}

static RegistrationRequest safe_dequeue(RequestQueueExperiment *experiment) {
    sem_wait_checked(&experiment->filled_slots);
    die_pthread(pthread_mutex_lock(&experiment->queue_mutex), "pthread_mutex_lock");

    int slot = experiment->head;
    RegistrationRequest request = experiment->slots[slot];
    experiment->occupied[slot] = 0;
    experiment->head = (slot + 1) % PC_QUEUE_CAPACITY;

    die_pthread(pthread_mutex_unlock(&experiment->queue_mutex), "pthread_mutex_unlock");
    if (sem_post(&experiment->empty_slots) == -1) {
        perror("sem_post");
        exit(EXIT_FAILURE);
    }
    return request;
}

static void unsafe_enqueue(RequestQueueExperiment *experiment,
                           RegistrationRequest request,
                           unsigned seed) {
    /* Intentionally unsynchronized read -> pause -> write sequence. */
    int slot = experiment->tail;
    forced_pause(seed);

    if (experiment->occupied[slot]) {
        die_pthread(pthread_mutex_lock(&experiment->stats_mutex), "pthread_mutex_lock");
        experiment->overwrite_collisions++;
        die_pthread(pthread_mutex_unlock(&experiment->stats_mutex), "pthread_mutex_unlock");
    }

    experiment->slots[slot] = request;
    forced_pause(seed + 1U);
    experiment->occupied[slot] = 1;
    experiment->tail = (slot + 1) % PC_QUEUE_CAPACITY;
}

static bool unsafe_queue_has_item(const RequestQueueExperiment *experiment) {
    for (int i = 0; i < PC_QUEUE_CAPACITY; ++i) {
        if (experiment->occupied[i]) {
            return true;
        }
    }
    return false;
}

static bool unsafe_try_dequeue(RequestQueueExperiment *experiment,
                               RegistrationRequest *request,
                               unsigned seed) {
    int start = experiment->head;
    int slot = -1;
    for (int offset = 0; offset < PC_QUEUE_CAPACITY; ++offset) {
        int candidate = (start + offset) % PC_QUEUE_CAPACITY;
        if (experiment->occupied[candidate]) {
            slot = candidate;
            break;
        }
    }
    if (slot < 0) {
        return false;
    }

    /* Multiple consumers can observe and consume the same slot here. */
    forced_pause(seed);
    *request = experiment->slots[slot];
    forced_pause(seed + 1U);
    experiment->occupied[slot] = 0;
    experiment->head = (slot + 1) % PC_QUEUE_CAPACITY;
    return true;
}

static void record_processed(RequestQueueExperiment *experiment,
                             RegistrationRequest request) {
    die_pthread(pthread_mutex_lock(&experiment->stats_mutex), "pthread_mutex_lock");
    experiment->processed++;
    if (request.id >= 0 && request.id < PC_TOTAL_REQUESTS) {
        experiment->seen[request.id]++;
    }
    die_pthread(pthread_mutex_unlock(&experiment->stats_mutex), "pthread_mutex_unlock");
}

static void *pc_producer(void *opaque) {
    PcThreadArg *argument = opaque;
    RequestQueueExperiment *experiment = argument->experiment;
    int producer = argument->worker_id;

    int barrier_result = pthread_barrier_wait(&experiment->producer_start);
    if (barrier_result != 0 && barrier_result != PTHREAD_BARRIER_SERIAL_THREAD) {
        die_pthread(barrier_result, "pthread_barrier_wait");
    }

    for (int sequence = 0; sequence < PC_REQUESTS_PER_PRODUCER; ++sequence) {
        RegistrationRequest request;
        request.id = producer * PC_REQUESTS_PER_PRODUCER + sequence;
        request.student_id = 20260000 + request.id;
        request.course_id = request.id % 3;

        if (experiment->mode == MODE_SAFE) {
            safe_enqueue(experiment, request);
        } else {
            unsafe_enqueue(experiment, request,
                           (unsigned)(producer * 101 + sequence * 17));
        }
    }
    return NULL;
}

static void *pc_consumer(void *opaque) {
    PcThreadArg *argument = opaque;
    RequestQueueExperiment *experiment = argument->experiment;
    int consumer = argument->worker_id;

    if (experiment->mode == MODE_SAFE) {
        for (;;) {
            RegistrationRequest request = safe_dequeue(experiment);
            if (request.id < 0) {
                break;
            }
            forced_pause((unsigned)(consumer * 29 + request.id));
            record_processed(experiment, request);
        }
        return NULL;
    }

    int empty_checks_after_finish = 0;
    unsigned poll_iteration = 0;
    for (;;) {
        RegistrationRequest request;
        if (unsafe_try_dequeue(experiment, &request,
                               (unsigned)(consumer * 211) + poll_iteration++)) {
            empty_checks_after_finish = 0;
            record_processed(experiment, request);
            continue;
        }

        if (atomic_load(&experiment->producers_finished) &&
            !unsafe_queue_has_item(experiment)) {
            if (++empty_checks_after_finish >= 20) {
                break;
            }
        }
        forced_pause((unsigned)(consumer + empty_checks_after_finish));
    }
    return NULL;
}

static void run_producer_consumer(SyncMode mode) {
    RequestQueueExperiment experiment;
    memset(&experiment, 0, sizeof(experiment));
    experiment.mode = mode;
    atomic_init(&experiment.producers_finished, 0);

    if (sem_init(&experiment.empty_slots, 0, PC_QUEUE_CAPACITY) == -1 ||
        sem_init(&experiment.filled_slots, 0, 0) == -1) {
        perror("sem_init");
        exit(EXIT_FAILURE);
    }
    die_pthread(pthread_mutex_init(&experiment.queue_mutex, NULL), "pthread_mutex_init");
    die_pthread(pthread_mutex_init(&experiment.stats_mutex, NULL), "pthread_mutex_init");
    die_pthread(pthread_barrier_init(&experiment.producer_start, NULL, PC_PRODUCERS),
                "pthread_barrier_init");

    pthread_t producers[PC_PRODUCERS];
    pthread_t consumers[PC_CONSUMERS];
    PcThreadArg producer_args[PC_PRODUCERS];
    PcThreadArg consumer_args[PC_CONSUMERS];

    for (int i = 0; i < PC_CONSUMERS; ++i) {
        consumer_args[i] = (PcThreadArg){.experiment = &experiment, .worker_id = i};
        die_pthread(pthread_create(&consumers[i], NULL, pc_consumer, &consumer_args[i]),
                    "pthread_create");
    }
    for (int i = 0; i < PC_PRODUCERS; ++i) {
        producer_args[i] = (PcThreadArg){.experiment = &experiment, .worker_id = i};
        die_pthread(pthread_create(&producers[i], NULL, pc_producer, &producer_args[i]),
                    "pthread_create");
    }
    for (int i = 0; i < PC_PRODUCERS; ++i) {
        die_pthread(pthread_join(producers[i], NULL), "pthread_join");
    }
    atomic_store(&experiment.producers_finished, 1);

    if (mode == MODE_SAFE) {
        RegistrationRequest stop = {.id = -1, .student_id = -1, .course_id = -1};
        for (int i = 0; i < PC_CONSUMERS; ++i) {
            safe_enqueue(&experiment, stop);
        }
    }
    for (int i = 0; i < PC_CONSUMERS; ++i) {
        die_pthread(pthread_join(consumers[i], NULL), "pthread_join");
    }

    int missing = 0;
    int duplicate_deliveries = 0;
    for (int i = 0; i < PC_TOTAL_REQUESTS; ++i) {
        if (experiment.seen[i] == 0) {
            missing++;
        } else if (experiment.seen[i] > 1) {
            duplicate_deliveries += experiment.seen[i] - 1;
        }
    }
    bool race_detected = missing != 0 || duplicate_deliveries != 0 ||
                         experiment.processed != PC_TOTAL_REQUESTS ||
                         experiment.overwrite_collisions != 0;

    printf("\n[Producer/Consumer - %s]\n", mode == MODE_SAFE ? "SAFE" : "UNSAFE");
    printf("  generated requests       : %d\n", PC_TOTAL_REQUESTS);
    printf("  processed deliveries     : %d\n", experiment.processed);
    printf("  missing request IDs      : %d\n", missing);
    printf("  duplicate deliveries     : %d\n", duplicate_deliveries);
    printf("  queue overwrite attempts : %d\n", experiment.overwrite_collisions);
    printf("  race condition detected  : %s\n", race_detected ? "YES" : "NO");

    pthread_barrier_destroy(&experiment.producer_start);
    pthread_mutex_destroy(&experiment.stats_mutex);
    pthread_mutex_destroy(&experiment.queue_mutex);
    sem_destroy(&experiment.filled_slots);
    sem_destroy(&experiment.empty_slots);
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

    printf("Course Registration - Producer/Consumer\n");
    printf("================================================\n");
    run_producer_consumer(mode);
    return EXIT_SUCCESS;
}
