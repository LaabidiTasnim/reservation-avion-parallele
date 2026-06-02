#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <pthread.h>
#include <semaphore.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/msg.h>
#include <sys/wait.h>
#include <sys/types.h>
#include <time.h>
#include <string.h>
#include <errno.h>
#include <stdarg.h>

#define MAX_SEATS 1024
#define MAX_CLIENTS 4096
#define MSG_SIZE 256

typedef struct {
    long mtype;
    char text[MSG_SIZE];
} log_msg_t;

typedef struct {
    int seat_count;
    int total_clients;

    int seats[MAX_SEATS];
    int client_reserved[MAX_CLIENTS];

    int reservations_done;

    sem_t mutex_reservation;
} shared_data_t;

typedef struct {
    int agency_id;
    int local_client_id;
    int global_client_id;
    int attempts;
    int workload;
    int msgid;
    shared_data_t *shared;
} thread_arg_t;

double now_seconds() {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec + ts.tv_nsec / 1000000000.0;
}

void heavy_work(int workload) {
    volatile unsigned long x = 0;

    for (int i = 0; i < workload; i++) {
        x += (unsigned long)((i * 2654435761u) ^ (x >> 1));
    }
}

void send_log(int msgid, const char *fmt, ...) {
    log_msg_t msg;
    msg.mtype = 1;

    va_list args;
    va_start(args, fmt);
    vsnprintf(msg.text, MSG_SIZE, fmt, args);
    va_end(args);

    msgsnd(msgid, &msg, strlen(msg.text) + 1, IPC_NOWAIT);
}

void drain_logs(int msgid) {
    log_msg_t msg;

    while (msgrcv(msgid, &msg, sizeof(msg.text), 0, IPC_NOWAIT) != -1) {
        printf("%s\n", msg.text);
    }
}

void safe_sem_wait(sem_t *sem) {
    while (sem_wait(sem) == -1) {
        if (errno != EINTR) {
            perror("sem_wait");
            exit(EXIT_FAILURE);
        }
    }
}

void *client_thread(void *arg) {
    thread_arg_t *targ = (thread_arg_t *)arg;

    shared_data_t *shared = targ->shared;

    unsigned int seed = (unsigned int)(
        time(NULL)
        ^ getpid()
        ^ (targ->global_client_id * 1103515245u)
    );

    for (int attempt = 1; attempt <= targ->attempts; attempt++) {
        heavy_work(targ->workload);

        int chosen_seat = rand_r(&seed) % shared->seat_count;

        safe_sem_wait(&shared->mutex_reservation);

        if (shared->client_reserved[targ->global_client_id] != -1) {
            sem_post(&shared->mutex_reservation);
            return NULL;
        }

        if (shared->seats[chosen_seat] == -1) {
            shared->seats[chosen_seat] = targ->global_client_id;
            shared->client_reserved[targ->global_client_id] = chosen_seat;
            shared->reservations_done++;

            sem_post(&shared->mutex_reservation);

            send_log(
                targ->msgid,
                "[SUCCESS] Agence %d | Client global %d | Siege %d reserve | Tentative %d",
                targ->agency_id,
                targ->global_client_id,
                chosen_seat + 1,
                attempt
            );

            return NULL;
        }

        sem_post(&shared->mutex_reservation);
    }

    send_log(
        targ->msgid,
        "[ECHEC]   Agence %d | Client global %d | Aucun siege obtenu apres %d tentatives",
        targ->agency_id,
        targ->global_client_id,
        targ->attempts
    );

    return NULL;
}

double run_sequential_benchmark(
    int agencies,
    int clients_per_agency,
    int seat_count,
    int attempts,
    int workload,
    int *reservations_out
) {
    int total_clients = agencies * clients_per_agency;

    int *seats = malloc(sizeof(int) * seat_count);
    int *client_reserved = malloc(sizeof(int) * total_clients);

    if (!seats || !client_reserved) {
        perror("malloc");
        exit(EXIT_FAILURE);
    }

    for (int i = 0; i < seat_count; i++) {
        seats[i] = -1;
    }

    for (int i = 0; i < total_clients; i++) {
        client_reserved[i] = -1;
    }

    int reservations = 0;

    double start = now_seconds();

    for (int agency = 0; agency < agencies; agency++) {
        for (int client = 0; client < clients_per_agency; client++) {
            int global_client_id = agency * clients_per_agency + client;

            unsigned int seed = (unsigned int)(
                12345u
                ^ (agency * 1009u)
                ^ (client * 9176u)
            );

            for (int attempt = 1; attempt <= attempts; attempt++) {
                heavy_work(workload);

                int chosen_seat = rand_r(&seed) % seat_count;

                if (client_reserved[global_client_id] != -1) {
                    break;
                }

                if (seats[chosen_seat] == -1) {
                    seats[chosen_seat] = global_client_id;
                    client_reserved[global_client_id] = chosen_seat;
                    reservations++;
                    break;
                }
            }
        }
    }

    double end = now_seconds();

    free(seats);
    free(client_reserved);

    *reservations_out = reservations;

    return end - start;
}

void run_parallel_simulation(
    int agencies,
    int clients_per_agency,
    int seat_count,
    int attempts,
    int workload,
    double sequential_time,
    int sequential_reservations
) {
    int total_clients = agencies * clients_per_agency;

    int shmid = shmget(IPC_PRIVATE, sizeof(shared_data_t), IPC_CREAT | 0666);

    if (shmid == -1) {
        perror("shmget");
        exit(EXIT_FAILURE);
    }

    shared_data_t *shared = shmat(shmid, NULL, 0);

    if (shared == (void *)-1) {
        perror("shmat");
        exit(EXIT_FAILURE);
    }

    shared->seat_count = seat_count;
    shared->total_clients = total_clients;
    shared->reservations_done = 0;

    for (int i = 0; i < MAX_SEATS; i++) {
        shared->seats[i] = -1;
    }

    for (int i = 0; i < MAX_CLIENTS; i++) {
        shared->client_reserved[i] = -1;
    }

    if (sem_init(&shared->mutex_reservation, 1, 1) == -1) {
        perror("sem_init");
        exit(EXIT_FAILURE);
    }

    int msgid = msgget(IPC_PRIVATE, IPC_CREAT | 0666);

    if (msgid == -1) {
        perror("msgget");
        exit(EXIT_FAILURE);
    }

    int start_pipe[2];

    if (pipe(start_pipe) == -1) {
        perror("pipe");
        exit(EXIT_FAILURE);
    }

    pid_t *pids = malloc(sizeof(pid_t) * agencies);

    if (!pids) {
        perror("malloc");
        exit(EXIT_FAILURE);
    }

    printf("\n========== SIMULATION PARALLELE ==========\n");
    printf("Agences/processus        : %d\n", agencies);
    printf("Clients/threads par agence: %d\n", clients_per_agency);
    printf("Nombre total de clients  : %d\n", total_clients);
    printf("Nombre de sieges         : %d\n", seat_count);
    printf("Tentatives par client    : %d\n", attempts);
    printf("Charge de calcul         : %d\n", workload);
    printf("==========================================\n\n");

    double start = now_seconds();

    for (int agency = 0; agency < agencies; agency++) {
        pid_t pid = fork();

        if (pid == -1) {
            perror("fork");
            exit(EXIT_FAILURE);
        }

        if (pid == 0) {
            close(start_pipe[1]);

            char go;
            if (read(start_pipe[0], &go, 1) != 1) {
                perror("read pipe");
                exit(EXIT_FAILURE);
            }

            close(start_pipe[0]);

            pthread_t *threads = malloc(sizeof(pthread_t) * clients_per_agency);
            thread_arg_t *args = malloc(sizeof(thread_arg_t) * clients_per_agency);

            if (!threads || !args) {
                perror("malloc");
                exit(EXIT_FAILURE);
            }

            send_log(msgid, "[INFO] Agence %d demarree avec %d clients", agency + 1, clients_per_agency);

            for (int client = 0; client < clients_per_agency; client++) {
                int global_client_id = agency * clients_per_agency + client;

                args[client].agency_id = agency + 1;
                args[client].local_client_id = client + 1;
                args[client].global_client_id = global_client_id;
                args[client].attempts = attempts;
                args[client].workload = workload;
                args[client].msgid = msgid;
                args[client].shared = shared;

                if (pthread_create(&threads[client], NULL, client_thread, &args[client]) != 0) {
                    perror("pthread_create");
                    exit(EXIT_FAILURE);
                }
            }

            for (int client = 0; client < clients_per_agency; client++) {
                pthread_join(threads[client], NULL);
            }

            send_log(msgid, "[INFO] Agence %d terminee", agency + 1);

            free(threads);
            free(args);

            shmdt(shared);

            exit(EXIT_SUCCESS);
        }

        pids[agency] = pid;
    }

    close(start_pipe[0]);

    for (int i = 0; i < agencies; i++) {
        write(start_pipe[1], "G", 1);
    }

    close(start_pipe[1]);

    int remaining = agencies;

    while (remaining > 0) {
        drain_logs(msgid);

        int status;
        pid_t finished = waitpid(-1, &status, WNOHANG);

        if (finished > 0) {
            remaining--;
        } else if (finished == 0) {
            usleep(50000);
        } else {
            if (errno != EINTR) {
                break;
            }
        }
    }

    drain_logs(msgid);

    double end = now_seconds();
    double parallel_time = end - start;

    int parallel_reservations = shared->reservations_done;
    int rejected_clients = total_clients - parallel_reservations;
    int free_seats = seat_count - parallel_reservations;

    printf("\n========== RESULTATS ==========\n");
    printf("Reservations reussies       : %d\n", parallel_reservations);
    printf("Clients sans reservation    : %d\n", rejected_clients);
    printf("Sieges libres restants      : %d\n", free_seats);
    printf("Temps sequentiel benchmark  : %.4f secondes\n", sequential_time);
    printf("Reservations en sequentiel  : %d\n", sequential_reservations);
    printf("Temps parallele             : %.4f secondes\n", parallel_time);

    if (parallel_time > 0.0) {
        printf("Speedup approx.             : %.2fx\n", sequential_time / parallel_time);
    }

    printf("================================\n");

    printf("\nEtat final des sieges :\n");

    for (int i = 0; i < seat_count; i++) {
        if (shared->seats[i] == -1) {
            printf("Siege %02d -> libre\n", i + 1);
        } else {
            printf("Siege %02d -> Client global %d\n", i + 1, shared->seats[i]);
        }
    }

    sem_destroy(&shared->mutex_reservation);

    shmdt(shared);
    shmctl(shmid, IPC_RMID, NULL);
    msgctl(msgid, IPC_RMID, NULL);

    free(pids);
}

void print_help(char *program_name) {
    printf("Utilisation : %s [options]\n", program_name);
    printf("\nOptions :\n");
    printf("  -a nombre   Nombre d'agences/processus. Defaut: 3\n");
    printf("  -c nombre   Nombre de clients/threads par agence. Defaut: 5\n");
    printf("  -s nombre   Nombre de sieges dans l'avion. Defaut: 10\n");
    printf("  -t nombre   Nombre de tentatives par client. Defaut: 4\n");
    printf("  -w nombre   Charge de calcul par tentative. Defaut: 20000\n");
    printf("  -h          Afficher l'aide\n");
    printf("\nExemple :\n");
    printf("  %s -a 4 -c 6 -s 15 -t 5 -w 40000\n", program_name);
}

int main(int argc, char *argv[]) {
    int agencies = 3;
    int clients_per_agency = 5;
    int seat_count = 10;
    int attempts = 4;
    int workload = 20000;

    int opt;

    while ((opt = getopt(argc, argv, "a:c:s:t:w:h")) != -1) {
        switch (opt) {
            case 'a':
                agencies = atoi(optarg);
                break;
            case 'c':
                clients_per_agency = atoi(optarg);
                break;
            case 's':
                seat_count = atoi(optarg);
                break;
            case 't':
                attempts = atoi(optarg);
                break;
            case 'w':
                workload = atoi(optarg);
                break;
            case 'h':
                print_help(argv[0]);
                return 0;
            default:
                print_help(argv[0]);
                return 1;
        }
    }

    if (agencies <= 0 || clients_per_agency <= 0 || seat_count <= 0 || attempts <= 0 || workload < 0) {
        fprintf(stderr, "Erreur : tous les parametres doivent etre positifs.\n");
        return 1;
    }

    if (seat_count > MAX_SEATS) {
        fprintf(stderr, "Erreur : nombre de sieges trop grand. Maximum = %d\n", MAX_SEATS);
        return 1;
    }

    if (agencies * clients_per_agency > MAX_CLIENTS) {
        fprintf(stderr, "Erreur : nombre total de clients trop grand. Maximum = %d\n", MAX_CLIENTS);
        return 1;
    }

    printf("========== BENCHMARK SEQUENTIEL ==========\n");

    int sequential_reservations = 0;

    double sequential_time = run_sequential_benchmark(
        agencies,
        clients_per_agency,
        seat_count,
        attempts,
        workload,
        &sequential_reservations
    );

    printf("Temps sequentiel : %.4f secondes\n", sequential_time);
    printf("Reservations sequentielles : %d\n", sequential_reservations);
    printf("==========================================\n");

    run_parallel_simulation(
        agencies,
        clients_per_agency,
        seat_count,
        attempts,
        workload,
        sequential_time,
        sequential_reservations
    );

    return 0;
} 



