#ifndef REPL_FANOUT_H
#define REPL_FANOUT_H

#include <stddef.h>
#include <stdint.h>

/* Token bucket that caps disk catch-up traffic. Live replication never goes through it. */
typedef struct catchupBucket {
    long long tokens; /* byte-microseconds */
    long long last_us;
} catchupBucket;

long long catchupBucketTake(catchupBucket *b, long long rate, long long want, int copies, long long now_us);
long long catchupAllowance(long long want, int copies, long long now_us);

/* What the catch-up queue needs from the server, so the unit tests can supply fakes. Every function but
 * read takes a client id and copes with a client that is gone. */
typedef struct catchupFanoutOps {
    /* Copies up to len suffix bytes from offset off into buf and returns how many, 0 once the backlog
     * covers off, -1 if the suffix no longer has off, CATCHUP_READ_WAIT if the bytes at off are still on
     * their way to the file. A 0 short of backlog_start() is taken as a read error. NULL means no DISK path. */
    long long (*read)(const char *replid, long long off, char *buf, long long len);
    int (*accept)(uint64_t id); /* sends +CONTINUE, -1 if the client is gone */
    /* Gap sent and the reply buffer drained: makes the client a replica, removes the hold under name (the
     * name it joined with) and continues it from the backlog at off. Until then the client is not flagged as
     * a replica, since the gap uses its reply buffer. */
    void (*done)(uint64_t id, const char *name, long long off);
    int (*write)(uint64_t id, const char *buf, long long len);        /* -1 if the client is gone */
    long long (*pending)(uint64_t id);                                /* queued output bytes, -1 if gone */
    void (*drop)(uint64_t id);                                        /* close the client */
    long long (*allow)(long long want, int copies, long long now_us); /* bandwidth cap, see catchupBucketTake */
    long long (*backlog_start)(void);                                 /* offset where read starts returning 0 */
    /* Moves a group's pin on the suffix file from offset from to offset to, so the size cap cannot evict
     * bytes the group has yet to read. from is -1 for a new group, to is -1 when the group ends. */
    void (*pin)(long long from, long long to);
    /* How many replicas that dropped together with the one named name are still disconnected and could ask
     * for offset start. A group waits out repl-catchup-delay-ms only while this is above 0. */
    int (*awaited)(long long start, const char *name);
} catchupFanoutOps;

typedef struct catchupFanoutStats {
    long long disk_bytes_read;   /* suffix bytes read, once per group */
    long long bytes_sent;        /* catch-up bytes written to replicas */
    long long groups;            /* shared reads started */
    long long waiters_coalesced; /* replicas that joined an existing group */
    long long fallbacks;         /* replicas closed mid catch-up (slow, timed out, output limit, stalled, read error,
                                  * backlog freed) */
    long long stalls;            /* groups closed because the gap stopped shrinking */
} catchupFanoutStats;

#define CATCHUP_READ_WAIT (-2)
#define CATCHUP_CHUNK (16 * 1024)
#define CATCHUP_HIGH_WATER (1024 * 1024)      /* stop a step once the fastest waiter has this much queued */
#define CATCHUP_SLOW_BYTES (64 * 1024 * 1024) /* a waiter this far behind is dropped */
#define CATCHUP_STALL_US (10 * 1000000LL)     /* a group whose gap sets no new low for this long is dropped */

extern catchupFanoutOps catchupOps;
extern catchupFanoutStats catchupStats;

struct client;
/* The DISK answer to PSYNC: queues c for the gap from offset. +CONTINUE goes out when its group
 * starts. C_ERR has sent nothing, so the caller can still full sync. */
int catchupFanoutServe(struct client *c, long long offset);
/* Adds client id to the waiting group for (replid, start), or a new one. name is
 * replicationGetReplicaName(c). C_ERR means do a full sync: no suffix reader yet, or this replica was
 * dropped from its last group. */
int catchupFanoutJoin(uint64_t id, const char *name, const char *replid, long long start, long long now_us);
/* Moves every group on by one step. Called once per event loop pass, with getMonotonicUs(): every
 * catch-up time is monotonic, so a wall clock step cannot start, stall or pause a group. Returns 1 if it
 * sent bytes or waits on the spill, so the caller comes back without sleeping: a capped group writes less
 * than a socket buffer, a finished spill wakes nobody, and either would otherwise wait for the next timer. */
int catchupFanoutStep(long long now_us);
/* Forgets every group and counter without touching clients. For tests. */
void catchupFanoutReset(void);
/* Closes every waiter and counts it as a fallback. Call wherever the backlog or the suffix file is freed or
 * the replicas are disconnected: a group left waiting would hand its replicas to a backlog that never held
 * their gap. remove_holds also removes each waiter's hold, so its next PSYNC takes a full sync. */
void catchupFanoutDropAll(int remove_holds);
/* Remembers waiter id as dropped, under the name it joined with, so its next PSYNC takes a full sync, and
 * counts a fallback. For a waiter the server closed on its own, such as for its output buffer limit. Does
 * nothing if id is not waiting. */
void catchupFanoutMarkDropped(uint64_t id);
/* Clears the mark for name. For a PSYNC that ended in a full sync without asking for a disk catch-up. */
void catchupFanoutForgetDropped(const char *name);
/* True from the join until the handoff or the close. */
int catchupFanoutHasWaiter(uint64_t id);
/* True while a waiter that joined under name is in a group. */
int catchupFanoutHasName(const char *name);
/* Groups waiting or sending; 0 means no catch-up is running. */
unsigned long catchupFanoutGroupCount(void);
/* Output buffer bytes queued for waiters. Like a replica's, they are left out of maxmemory. */
size_t catchupFanoutOutputBytes(void);

#endif
