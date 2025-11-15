/***************************************************************************
 * Original Lamport Mutual Exclusion Algorithm
 * Adapted into the SAME simulation framework as gme_protocol.c
 * This allows 1-to-1 comparison between:
 *
 *   ● Your GME Token-based Group Mutual Exclusion
 *   ● Original Lamport Mutual Exclusion
 *
 * Everything is IDENTICAL except the algorithm itself.
 ***************************************************************************/

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <mpi.h>
#include <stdbool.h>
#include <unistd.h>
#include <time.h>

// ---------------- Same Simulation Parameters as GME ----------------
const double SIMULATION_TIME_SEC = 15.0;
const double MIN_CS_TIME = 0.5;
const double MAX_CS_TIME = 1.0;

// ---------------- Message Tags ----------------
enum { REQ = 1, ACK = 2, REL = 3, TERMINATE_MSG = 99 };

// ---------------- Global State ----------------
int world_rank, world_size;

int lamport_clock = 0;  
bool requesting = false;
bool in_cs = false;

double cs_end_time = 0.0;

bool shutting_down = false;
bool running = true;

int outstanding_acks;  
int my_ts = -1;         

// Queue of requests: each process keeps timestamps of others
int *request_ts;  // request_ts[p] = timestamp of p’s most recent REQUEST

// ---------------- Utility: Logging ----------------
void log_message(const char *msg) {
    printf("[P%d @ %.2fs] %s\n", world_rank, MPI_Wtime(), msg);
    fflush(stdout);
}

// Random double range
double get_random_double(double a, double b) {
    return a + ((double)rand() / RAND_MAX) * (b - a);
}

// Lamport clock updates
void lamport_event() { lamport_clock++; }
void lamport_receive(int ts) { lamport_clock = (lamport_clock > ts ? lamport_clock : ts) + 1; }

// ---------------- Send Messages ----------------
void send_msg(int dest, int tag, int ts) {
    int payload[2] = {ts, world_rank};
    MPI_Send(payload, 2, MPI_INT, dest, tag, MPI_COMM_WORLD);
}

// ---------------- Request Critical Section ----------------
void request_cs() {
    if (shutting_down) return;

    requesting = true;
    lamport_event();
    my_ts = lamport_clock;

    outstanding_acks = world_size - 1;

    char buf[128];
    sprintf(buf, "REQUESTING CS at LTS=%d", my_ts);
    log_message(buf);

    for (int p = 0; p < world_size; p++) {
        if (p != world_rank) {
            send_msg(p, REQ, my_ts);
        }
    }
}

// ---------------- Check if Allowed to Enter CS ----------------
bool can_enter_cs() {
    // Must have all ACKs
    if (outstanding_acks > 0) return false;

    // My request must have the smallest timestamp in the system
    for (int p = 0; p < world_size; p++) {
        if (request_ts[p] == -1) continue; // no request from p

        if (request_ts[p] < my_ts) return false;
        if (request_ts[p] == my_ts && p < world_rank) return false;
    }

    return true;
}

// ---------------- Enter CS ----------------
void enter_cs() {
    in_cs = true;
    requesting = false;

    double cs_time = get_random_double(MIN_CS_TIME, MAX_CS_TIME);
    cs_end_time = MPI_Wtime() + cs_time;

    char buf[128];
    sprintf(buf, "==> ENTERED CS. Will stay %.2fs", cs_time);
    log_message(buf);
}

// ---------------- Exit CS ----------------
void exit_cs() {
    in_cs = false;
    request_ts[world_rank] = -1;

    log_message("<== EXITED CS");

    lamport_event();
    for (int p = 0; p < world_size; p++) {
        if (p != world_rank) {
            send_msg(p, REL, lamport_clock);
        }
    }
}

// ---------------- Handle Incoming Messages ----------------
void handle_messages() {
    int flag;
    MPI_Status st;

    MPI_Iprobe(MPI_ANY_SOURCE, MPI_ANY_TAG, MPI_COMM_WORLD, &flag, &st);
    if (!flag) return;

    int payload[2];
    MPI_Recv(payload, 2, MPI_INT, st.MPI_SOURCE, st.MPI_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

    int ts = payload[0];
    int sender = payload[1];

    lamport_receive(ts);

    if (shutting_down) return;

    if (st.MPI_TAG == REQ) {
        request_ts[sender] = ts;

        // Decide if I should ACK immediately
        bool defer = false;

        if (in_cs) defer = true;
        else if (requesting) {
            if (my_ts < ts) defer = true;
            if (my_ts == ts && world_rank < sender) defer = true;
        }

        if (!defer) {
            send_msg(sender, ACK, lamport_clock);
        }
        // Else: defer ACK → sent after we exit CS=

    } else if (st.MPI_TAG == ACK) {
        outstanding_acks--;

    } else if (st.MPI_TAG == REL) {
        request_ts[sender] = -1;

    } else if (st.MPI_TAG == TERMINATE_MSG) {
        shutting_down = true;
        log_message("Received TERMINATE. Entering drain mode.");
    }
}

// ---------------- MAIN ----------------
int main(int argc, char **argv) {
    MPI_Init(&argc, &argv);

    MPI_Comm_rank(MPI_COMM_WORLD, &world_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &world_size);

    srand(time(NULL) + world_rank * 1337);

    request_ts = malloc(world_size * sizeof(int));
    for (int i = 0; i < world_size; i++) request_ts[i] = -1;

    double start = MPI_Wtime();
    double last_req_time = start;

    log_message("Process started.");

    while (running) {
        double now = MPI_Wtime();

        // Shutdown trigger from rank 0
        if (!shutting_down && world_rank == 0 && now - start >= SIMULATION_TIME_SEC) {
            log_message("SIM OVER → broadcasting TERMINATE");
            for (int p = 1; p < world_size; p++)
                MPI_Send(NULL, 0, MPI_INT, p, TERMINATE_MSG, MPI_COMM_WORLD);
            shutting_down = true;
        }

        handle_messages();

        if (in_cs && now >= cs_end_time) {
            exit_cs();
        }

        if (requesting && !in_cs && can_enter_cs()) {
            enter_cs();
        }

        if (!shutting_down && !in_cs && !requesting &&
            now - last_req_time >= get_random_double(1.0, 3.0)) {

            request_cs();
            last_req_time = now;
        }

        if (shutting_down && !in_cs && !requesting) {
            running = false;
        }

        usleep(5000);
    }

    log_message("Shutting down...");

    while (1) {
        int flag;
        MPI_Status st;
        MPI_Iprobe(MPI_ANY_SOURCE, MPI_ANY_TAG, MPI_COMM_WORLD, &flag, &st);
        if (!flag) break;
        MPI_Recv(NULL, 2, MPI_INT, st.MPI_SOURCE, st.MPI_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    }

    MPI_Barrier(MPI_COMM_WORLD);
    log_message("Finalized.");

    free(request_ts);
    MPI_Finalize();
    return 0;
}
