#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <mpi.h>
#include <time.h>       // For time()
#include <unistd.h>     // For usleep()
#include <stdbool.h>    // For bool
#include <math.h>       // For fmax

// --- Configuration ---
const int NUM_SESSIONS = 3;
const double SIMULATION_TIME_SEC = 15.0;
const double MIN_CS_TIME = 0.5;
const double MAX_CS_TIME = 1.0;
const int INITIAL_QUEUE_CAPACITY = 8;

// --- MPI message tags ---
enum MessageTag {
    REQUEST_MSG = 1,
    EXTENSION_MSG = 2,
    SESSION_DECLARATION_MSG = 3,
    EXTENDED_MSG = 4,
    SEND_TOKEN_MSG = 5,
    TERMINATE_MSG = 99
};

// --- Data Structures ---
// Added fields origin_pid and hops to detect forwarding loops / excessive hops
struct Request {
    int pid;
    int session;
    double time_required;
    int origin_pid;   // who originally issued the request
    int hops;         // how many times forwarded
};
typedef struct Request Request;

// Token with a dynamic array for the queue
struct Token {
    Request* queue;
    int queue_size;         //how many request are in the queue
    int queue_capacity;     //how many max requests there can be
};
typedef struct Token Token;

struct SessionDeclaration {
    int session;            //session id
    double expired_time;    //in how long the session expires
    int pivot_pid;          //rank of the token owner
                            //pivot is the process that currently holds the token
};
typedef struct SessionDeclaration SessionDeclaration;

struct ExtendedInfo {
    double new_expired_time;    //extension of the time allocated for a session. the pivot either approves or rejects 
};                              
typedef struct ExtendedInfo ExtendedInfo;

// --- Process State Variables ---
int world_rank, world_size;
int pt_rank;
int current_session = 0;
double expired_time = -1.0;
bool extended = false;
int status = 0;               // 1 = I'm pivot & session active; 0 = not pivot/idle
bool has_token = false;
bool in_cs = false;
bool wants_to_enter = false;
double cs_work_ends_at = 0.0;
Token token;
Request my_request;

bool running = true;
bool shutting_down = false;   // NEW: termination phase

// --- Utility Functions ---
//prints the log messages (formatted)
void log_message(const char* msg) {
    double current_time = MPI_Wtime();
    printf("[P%d @ %.2fs] %s\n", world_rank, current_time, msg);
    fflush(stdout); // Ensure message prints immediately
}

//returns a random double between min and max
double get_random_double(double min, double max) {
    double scale = rand() / (double)RAND_MAX; // 0.0 to 1.0
    return min + scale * (max - min);
}

int get_random_session() {
    return (rand() % NUM_SESSIONS) + 1;
}

// --- Token Queue Management ---

void init_queue(Token* t) {
    t->queue_size = 0;
    t->queue_capacity = INITIAL_QUEUE_CAPACITY;
    t->queue = (Request*)malloc(t->queue_capacity * sizeof(Request));
    if (t->queue == NULL) {
        log_message("FATAL: Failed to allocate token queue");
        MPI_Abort(MPI_COMM_WORLD, 1);
    }
}

void push_to_queue(Token* t, Request req) {
    if (t->queue_size == t->queue_capacity) {
        int new_cap = t->queue_capacity * 2;     //double the size of the dynamic array
        Request* new_buf = (Request*)realloc(t->queue, new_cap * sizeof(Request));
        if (new_buf == NULL) {
            log_message("FATAL: Failed to reallocate token queue");
            MPI_Abort(MPI_COMM_WORLD, 1);
        }
        t->queue = new_buf;
        t->queue_capacity = new_cap;
    }
    t->queue[t->queue_size++] = req;
}

// Remove all requests for a given session
void remove_from_queue_by_session(Token* t, int session_id) {
    int i = 0, j = 0;
    for (i = 0; i < t->queue_size; i++) {
        if (t->queue[i].session != session_id) {
            if (i != j) {
                t->queue[j] = t->queue[i];
            }
            j++;
        }
    }
    t->queue_size = j;
}

Request pop_from_queue(Token* t) {
    Request req = t->queue[0];
    for (int i = 0; i < t->queue_size - 1; i++) {
        t->queue[i] = t->queue[i+1];
    }
    t->queue_size--;
    return req;
}

void clear_queue(Token* t) {
    t->queue_size = 0;
}

void free_queue(Token* t) {
    free(t->queue);
    t->queue = NULL;
    t->queue_size = 0;
    t->queue_capacity = 0;
}

// --- Core Protocol Logic ---

void enter_critical_section(double work_time) {
    in_cs = true;
    wants_to_enter = false;
    cs_work_ends_at = MPI_Wtime() + work_time;

    char log_buf[200];
    sprintf(log_buf, "==> ENTERED CS for session %d. Will stay for %.2fs.", current_session, work_time);
    log_message(log_buf);
}

void entry_section() {
    if (wants_to_enter || shutting_down) return;  // NEW: block new work during shutdown

    wants_to_enter = true;
    my_request.pid = world_rank;
    my_request.session = get_random_session();
    my_request.time_required = get_random_double(MIN_CS_TIME, MAX_CS_TIME);
    my_request.origin_pid = world_rank; // newly created request
    my_request.hops = 0;

    char log_buf[200];
    sprintf(log_buf, "Wants to join session %d for %.2fs.", my_request.session, my_request.time_required);
    log_message(log_buf);

    if (current_session == my_request.session && current_session != 0) {
        if (expired_time > MPI_Wtime() + my_request.time_required) {
            log_message("Session is active and has enough time. Joining concurrently.");
            enter_critical_section(my_request.time_required);
        } else {
            if (!shutting_down) {
                sprintf(log_buf, "Session is active but not enough time. Sending ExtensionMsg to P%d.", pt_rank);
                log_message(log_buf);
                MPI_Send(&my_request, sizeof(Request), MPI_BYTE, pt_rank, EXTENSION_MSG, MPI_COMM_WORLD);
            } else {
                log_message("Shutdown active: not sending ExtensionMsg.");
            }
        }
    } else {
        if (!shutting_down) {
            sprintf(log_buf, "Different session active or no session. Sending RequestMsg to P%d.", pt_rank);
            log_message(log_buf);
            MPI_Send(&my_request, sizeof(Request), MPI_BYTE, pt_rank, REQUEST_MSG, MPI_COMM_WORLD);
        } else {
            log_message("Shutdown active: not sending RequestMsg.");
        }
    }
}

// Helper to serialize and send the token
void send_token(int dest_pid) {
    if (shutting_down) {
        log_message("Suppressed send_token during shutdown.");
        return; // NEW: do not send token during shutdown
    }

    int queue_size_bytes = sizeof(int);
    int queue_data_bytes = token.queue_size * sizeof(Request);
    int buffer_size = queue_size_bytes + queue_data_bytes;

    char* buffer = (char*)malloc(buffer_size);
    if (buffer == NULL) {
        log_message("FATAL: Failed to allocate send buffer for token");
        MPI_Abort(MPI_COMM_WORLD, 1);
    }

    memcpy(buffer, &token.queue_size, queue_size_bytes);
    if (token.queue_size > 0) {
        memcpy(buffer + queue_size_bytes, token.queue, queue_data_bytes);
    }

    MPI_Send(buffer, buffer_size, MPI_BYTE, dest_pid, SEND_TOKEN_MSG, MPI_COMM_WORLD);

    free(buffer);
    has_token = false;
    clear_queue(&token);
}

// Implements "Upon receipt of the Token"
void handle_token_receipt(MPI_Status* probe_status) {
    int buffer_size;
    MPI_Get_count(probe_status, MPI_BYTE, &buffer_size);

    char* buffer = NULL;
    if (buffer_size > 0) {
        buffer = (char*)malloc(buffer_size);
        if (buffer == NULL) {
            log_message("FATAL: Failed to allocate receive buffer for token");
            MPI_Abort(MPI_COMM_WORLD, 1);
        }
    }

    MPI_Recv(buffer, buffer_size, MPI_BYTE, probe_status->MPI_SOURCE, SEND_TOKEN_MSG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

    // If shutting down, just consume and drop the token payload.
    if (shutting_down) {
        if (buffer) free(buffer);
        // Do NOT change pivot/session state during shutdown
        return;
    }

    // Deserialize token
    int queue_size_bytes = sizeof(int);
    int queue_size = 0;
    if (buffer_size >= queue_size_bytes) {
        memcpy(&queue_size, buffer, queue_size_bytes);
    } else {
        queue_size = 0;
    }

    clear_queue(&token); // Clear old data
    if (queue_size > token.queue_capacity) {
        Request* new_buf = (Request*)realloc(token.queue, queue_size * sizeof(Request));
        if (new_buf == NULL) {
            log_message("FATAL: Failed to reallocate token queue during receive");
            MPI_Abort(MPI_COMM_WORLD, 1);
        }
        token.queue = new_buf;
        token.queue_capacity = queue_size;
    }

    if (queue_size > 0) {
        memcpy(token.queue, buffer + queue_size_bytes, queue_size * sizeof(Request));
    }
    token.queue_size = queue_size;
    free(buffer);

    has_token = true;
    pt_rank = world_rank;
    extended = false;

    // Determine pivot session:
    int pivot_session = -1;
    double max_time = 0.0;
    if (wants_to_enter) {
        pivot_session = my_request.session;
        max_time = my_request.time_required;
    } else if (token.queue_size > 0) {
        pivot_session = token.queue[0].session;
        for (int i = 0; i < token.queue_size; ++i) {
            if (token.queue[i].session == pivot_session) {
                max_time = fmax(max_time, token.queue[i].time_required);
            }
        }
    }

    char log_buf[256];
    if (pivot_session != -1) {
        current_session = pivot_session;
        if (wants_to_enter) max_time = fmax(max_time, my_request.time_required);
        expired_time = MPI_Wtime() + max_time;
        status = 1;

        // Broadcast session declaration
        SessionDeclaration decl = {current_session, expired_time, world_rank};
        sprintf(log_buf, "Got the token! Declaring SESSION %d until %.2f.", current_session, expired_time);
        log_message(log_buf);

        for (int i = 0; i < world_size; ++i) {
            if (i != world_rank && !shutting_down) {
                MPI_Send(&decl, sizeof(SessionDeclaration), MPI_BYTE, i, SESSION_DECLARATION_MSG, MPI_COMM_WORLD);
            }
        }

        // Delete all requests for this session from queue
        remove_from_queue_by_session(&token, current_session);

        // If I wanted this session, enter CS
        if (wants_to_enter && my_request.session == current_session) {
            enter_critical_section(my_request.time_required);
        }
    } else {
        status = 0;
        current_session = 0;
        expired_time = -1.0;
        sprintf(log_buf, "Got the token but no pending session requests. Keeping token.");
        log_message(log_buf);
    }
}

// Implements "Session processing section"
void check_messages() {
    int flag;
    MPI_Status mpi_status;
    MPI_Iprobe(MPI_ANY_SOURCE, MPI_ANY_TAG, MPI_COMM_WORLD, &flag, &mpi_status);

    if (!flag) return;

    char log_buf[200];

    // During shutdown: consume & drop everything
    if (shutting_down) {
        switch (mpi_status.MPI_TAG) {
            case REQUEST_MSG:
            case EXTENSION_MSG: {
                Request req;
                MPI_Recv(&req, sizeof(Request), MPI_BYTE, mpi_status.MPI_SOURCE, mpi_status.MPI_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                // Drop silently
                break;
            }
            case SESSION_DECLARATION_MSG: {
                SessionDeclaration decl;
                MPI_Recv(&decl, sizeof(SessionDeclaration), MPI_BYTE, mpi_status.MPI_SOURCE, SESSION_DECLARATION_MSG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                // Minimal local state update (optional)
                current_session = decl.session;
                expired_time = decl.expired_time;
                pt_rank = decl.pivot_pid;
                break;
            }
            case EXTENDED_MSG: {
                ExtendedInfo ext_info;
                MPI_Recv(&ext_info, sizeof(ExtendedInfo), MPI_BYTE, mpi_status.MPI_SOURCE, EXTENDED_MSG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                // Drop
                break;
            }
            case SEND_TOKEN_MSG: {
                // Receive exact payload and drop it
                int buffer_size;
                MPI_Get_count(&mpi_status, MPI_BYTE, &buffer_size);
                char* buffer = buffer_size > 0 ? (char*)malloc(buffer_size) : NULL;
                if (buffer_size > 0 && buffer == NULL) {
                    log_message("FATAL: Failed to allocate buffer during shutdown token recv");
                    MPI_Abort(MPI_COMM_WORLD, 1);
                }
                MPI_Recv(buffer, buffer_size, MPI_BYTE, mpi_status.MPI_SOURCE, SEND_TOKEN_MSG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                if (buffer) free(buffer);
                break;
            }
            case TERMINATE_MSG: {
                // Consume TERMINATE (may be duplicated)
                MPI_Recv(NULL, 0, MPI_BYTE, mpi_status.MPI_SOURCE, TERMINATE_MSG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                break;
            }
            default: {
                // Generic consume
                MPI_Recv(NULL, 0, MPI_BYTE, mpi_status.MPI_SOURCE, mpi_status.MPI_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                break;
            }
        }
        return;
    }

    // Normal operation:
    switch (mpi_status.MPI_TAG) {

        case REQUEST_MSG: {
            Request req;
            MPI_Recv(&req, sizeof(Request), MPI_BYTE, mpi_status.MPI_SOURCE, REQUEST_MSG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

            if (status == 0 && pt_rank == world_rank) {
                sprintf(log_buf, "Received RequestMsg from P%d while idle. Sending token.", req.pid);
                log_message(log_buf);
                send_token(req.pid);
            }
            else if (status == 0 && pt_rank != world_rank) {
                // --- NEW SAFETY CHECKS BEFORE FORWARDING ---
                // If we are shutting down, do not forward
                if (shutting_down) {
                    sprintf(log_buf, "Shutdown active: dropping RequestMsg from P%d instead of forwarding.", req.pid);
                    log_message(log_buf);
                    break;
                }

                // Avoid forwarding to self or trivial loops
                if (pt_rank == req.pid || pt_rank == world_rank) {
                    sprintf(log_buf, "Dropping RequestMsg from P%d: pt_rank == req.pid || pt_rank == world_rank (avoid loop).", req.pid);
                    log_message(log_buf);
                    break;
                }

                // Basic hop-limit: if hops exceed world_size, drop to avoid infinite forwarding loops
                if (req.hops > world_size) {
                    sprintf(log_buf, "Dropped RequestMsg from P%d due to excessive hops (%d).", req.pid, req.hops);
                    log_message(log_buf);
                    break;
                }

                req.hops++; // increment hop count
                sprintf(log_buf, "Not pivot. Forwarding RequestMsg from P%d to P%d. (hops=%d)", req.pid, pt_rank, req.hops);
                log_message(log_buf);
                MPI_Send(&req, sizeof(Request), MPI_BYTE, pt_rank, REQUEST_MSG, MPI_COMM_WORLD);
            }
            else {
                sprintf(log_buf, "Pivot: Appending Request from P%d to queue.", req.pid);
                log_message(log_buf);
                push_to_queue(&token, req);
            }
            break;
        }

        case EXTENSION_MSG: {
            Request req;
            MPI_Recv(&req, sizeof(Request), MPI_BYTE, mpi_status.MPI_SOURCE, EXTENSION_MSG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            sprintf(log_buf, "Pivot: Received ExtensionMsg from P%d.", req.pid);
            log_message(log_buf);

            if (!extended || token.queue_size == 0) {
                extended = true;
                expired_time += req.time_required;
                ExtendedInfo ext_info = {expired_time};
                sprintf(log_buf, "Granting extension. New expiry: %.2f", expired_time);
                log_message(log_buf);
                if (!shutting_down) {
                    MPI_Send(&ext_info, sizeof(ExtendedInfo), MPI_BYTE, req.pid, EXTENDED_MSG, MPI_COMM_WORLD);
                } else {
                    log_message("Shutdown active: not sending ExtendedMsg.");
                }
            }
            else if (expired_time > MPI_Wtime() + req.time_required) {
                ExtendedInfo ext_info = {expired_time};
                sprintf(log_buf, "Extension already covers request. Informing P%d.", req.pid);
                log_message(log_buf);
                if (!shutting_down) {
                    MPI_Send(&ext_info, sizeof(ExtendedInfo), MPI_BYTE, req.pid, EXTENDED_MSG, MPI_COMM_WORLD);
                } else {
                    log_message("Shutdown active: not sending ExtendedMsg.");
                }
            }
            else {
                sprintf(log_buf, "Cannot extend again. Appending request from P%d to queue.", req.pid);
                log_message(log_buf);
                push_to_queue(&token, req);
            }
            break;
        }

        case EXTENDED_MSG: {
            ExtendedInfo ext_info;
            MPI_Recv(&ext_info, sizeof(ExtendedInfo), MPI_BYTE, mpi_status.MPI_SOURCE, EXTENDED_MSG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            expired_time = ext_info.new_expired_time;
            sprintf(log_buf, "Extension granted! New expiry: %.2f.", expired_time);
            log_message(log_buf);
            if (wants_to_enter && my_request.session == current_session && !in_cs) {
                enter_critical_section(my_request.time_required);
            }
            break;
        }

        case SESSION_DECLARATION_MSG: {
            SessionDeclaration decl;
            MPI_Recv(&decl, sizeof(SessionDeclaration), MPI_BYTE, mpi_status.MPI_SOURCE, SESSION_DECLARATION_MSG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

            sprintf(log_buf, "Heard declaration for SESSION %d by P%d.", decl.session, decl.pivot_pid);
            log_message(log_buf);
            current_session = decl.session;
            expired_time = decl.expired_time;
            pt_rank = decl.pivot_pid;
            status = 0;
            extended = false;

            if (wants_to_enter && my_request.session == current_session) {
                if (expired_time > MPI_Wtime() + my_request.time_required) {
                    log_message("This is my session! Joining concurrently.");
                    enter_critical_section(my_request.time_required);
                } else {
                    log_message("This is my session, but not enough time. Requesting extension.");
                    if (!shutting_down) {
                        MPI_Send(&my_request, sizeof(Request), MPI_BYTE, pt_rank, EXTENSION_MSG, MPI_COMM_WORLD);
                    } else {
                        log_message("Shutdown active: not sending ExtensionMsg.");
                    }
                }
            }
            break;
        }

        case SEND_TOKEN_MSG: {
            handle_token_receipt(&mpi_status);
            break;
        }

        case TERMINATE_MSG: {
            // receive zero-length terminate message to clear it from the queue
            MPI_Recv(NULL, 0, MPI_BYTE, mpi_status.MPI_SOURCE, TERMINATE_MSG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
            shutting_down = true;           // NEW: enter drain mode
            // Do not set running=false here; keep draining inside main loop and post-loop
            log_message("Received TERMINATE. Entering shutdown drain mode.");
            break;
        }
    }
}

// --- Main Simulation Loop ---
int main(int argc, char** argv) {
    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &world_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &world_size);

    srand((unsigned int)(time(NULL) + world_rank * 131));

    init_queue(&token);
    pt_rank = 0; // Process 0 starts as token holder
    if (world_rank == 0) {
        has_token = true;
        log_message("Starting as initial token holder (PT).");
    }

    double start_time = MPI_Wtime();
    double last_action_time = start_time;
    char log_buf[200];

    while (running) {
        double current_time = MPI_Wtime();

        // 1. Simulation Termination trigger (rank 0)
        if (!shutting_down && world_rank == 0 && (current_time - start_time) > SIMULATION_TIME_SEC) {
            log_message("Simulation time over. Initiating graceful shutdown...");

            // Step 1: Tell everyone to stop sending application messages
            shutting_down = true;
            for (int i = 0; i < world_size; ++i) {
                if (i == world_rank) continue;
                MPI_Send(NULL, 0, MPI_BYTE, i, TERMINATE_MSG, MPI_COMM_WORLD);
            }

            // Step 2: Wait for all ranks to enter shutdown mode
            MPI_Barrier(MPI_COMM_WORLD);
            log_message("All ranks acknowledged shutdown. Beginning drain phase.");
        }


        // 2. Check for incoming messages (will drain if shutting_down)
        check_messages();

        // 3. Handle CS exit
        if (in_cs && current_time > cs_work_ends_at) {
            in_cs = false;
            sprintf(log_buf, "<== EXITED CS for session %d.", current_session);
            log_message(log_buf);
        }

        // 4. Handle Pivot 'Exit Section' logic (skip sending during shutdown)
        if (!shutting_down && status == 1 && !in_cs && expired_time > 0.0 && current_time > expired_time) {
            sprintf(log_buf, "Pivot: My work is done and session %d has expired.", current_session);
            log_message(log_buf);
            status = 0;
            extended = false;

            if (token.queue_size > 0) {
                Request next_req = token.queue[0];
                sprintf(log_buf, "Passing token to P%d for session %d.", next_req.pid, next_req.session);
                log_message(log_buf);
                send_token(next_req.pid);
            } else {
                log_message("Pivot: Queue is empty. Keeping token.");
            }
            current_session = 0;
            expired_time = -1.0;
        }

        // 5. Simulate Non-Critical Section work (disabled during shutdown)
        if (!shutting_down && !in_cs && !wants_to_enter &&
            (current_time - last_action_time > get_random_double(1.0, 3.0))) {
            if (get_random_double(0.0, 1.0) < 0.5) { // 50% chance to request
                entry_section();
            }
            last_action_time = current_time;
        }

        // 6. Decide when to leave the loop
        // If we're shutting down and not in CS anymore, we can exit loop and run a final drain.
        if (shutting_down && !in_cs) {
            running = false;
        }

        usleep(10000); // 10ms sleep
    }

    log_message("Shutting down.");

    // --- FINAL DRAIN: consume any remaining in-flight messages before finalize ---
    while (1) {
        int flag;
        MPI_Status st;
        MPI_Iprobe(MPI_ANY_SOURCE, MPI_ANY_TAG, MPI_COMM_WORLD, &flag, &st);
        if (!flag) break;

        switch (st.MPI_TAG) {
            case REQUEST_MSG:
            case EXTENSION_MSG: {
                Request req;
                MPI_Recv(&req, sizeof(Request), MPI_BYTE, st.MPI_SOURCE, st.MPI_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                break;
            }
            case SESSION_DECLARATION_MSG: {
                SessionDeclaration decl;
                MPI_Recv(&decl, sizeof(SessionDeclaration), MPI_BYTE, st.MPI_SOURCE, SESSION_DECLARATION_MSG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                // optional: update local state
                break;
            }
            case EXTENDED_MSG: {
                ExtendedInfo info;
                MPI_Recv(&info, sizeof(ExtendedInfo), MPI_BYTE, st.MPI_SOURCE, EXTENDED_MSG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                break;
            }
            case SEND_TOKEN_MSG: {
                int sz; MPI_Get_count(&st, MPI_BYTE, &sz);
                char* tmp = sz > 0 ? (char*)malloc(sz) : NULL;
                if (sz > 0 && tmp == NULL) {
                    log_message("FATAL: Failed to allocate buffer in final drain");
                    MPI_Abort(MPI_COMM_WORLD, 1);
                }
                MPI_Recv(tmp, sz, MPI_BYTE, st.MPI_SOURCE, SEND_TOKEN_MSG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                if (tmp) free(tmp);
                break;
            }
            case TERMINATE_MSG: {
                MPI_Recv(NULL, 0, MPI_BYTE, st.MPI_SOURCE, TERMINATE_MSG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                break;
            }
            default: {
                // Generic consume (zero-length)
                MPI_Recv(NULL, 0, MPI_BYTE, st.MPI_SOURCE, st.MPI_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                break;
            }
        }
    }

    // Synchronize all processes before finalizing
    MPI_Barrier(MPI_COMM_WORLD);
    log_message("Acknowledged TERMINATE. Entering drain mode.");

    // Give a brief grace period so any in-flight messages are delivered and consumed
    // (helps avoid races where a send happens right after a barrier)
    usleep(300000); // 300ms

    // Final synchronization to ensure everyone has finished draining
    MPI_Barrier(MPI_COMM_WORLD);
    log_message("All processes drained messages. Safe to finalize.");

    free_queue(&token);
    MPI_Finalize();
    return 0;
}
