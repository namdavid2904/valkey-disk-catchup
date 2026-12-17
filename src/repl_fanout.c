/* Disk catch-up for replicas that reconnect after the backlog has dropped the bytes they missed.
 *
 * The PSYNC decide step answers DISK by calling catchupFanoutServe(). The replica joins a group of
 * replicas that asked for the same (replid, offset) within repl-catchup-delay-ms. When the delay is
 * up, the group gets +CONTINUE and reads the gap once from the suffix file through catchupOps.read,
 * writing every chunk to each replica in it (a "waiter") within repl-catchup-max-mib-per-sec. Once the
 * read reaches the backlog, each waiter whose reply buffer has drained becomes an ordinary replica,
 * attached to the backlog where the read stopped. The rest of the stream comes from there.
 *
 * A waiter is closed, and its next PSYNC takes a full sync, if it falls CATCHUP_SLOW_BYTES behind its
 * group, reads none of its output for repl-timeout, reaches the replica output buffer limit, or its group
 * stops gaining on the backlog or fails a read. Freeing the backlog closes every waiter.
 *
 * Waiters are client ids, never client pointers, so a client freed at any time just stops answering. */

#include "server.h"
#include "module.h"
#include "repl_fanout.h"
#include "repl_suffix.h"
#include "monotonic.h"

/* Grants each of copies receivers up to want bytes at rate bytes/s in total, bursting at most one second
 * of rate, and returns the bytes per receiver. Rate 0 is unlimited. Tokens are byte-microseconds, so steps
 * shorter than a byte's worth of time still add up, and what can't be split across copies stays for the
 * next call. At the top rate a second of tokens is about 1.05e18, under LLONG_MAX even doubled. */
long long catchupBucketTake(catchupBucket *b, long long rate, long long want, int copies, long long now_us) {
    if (rate <= 0) return want;
    long long elapsed = now_us - b->last_us;
    if (elapsed < 0) elapsed = 0;
    if (elapsed > 1000000) elapsed = 1000000;
    b->last_us = now_us;
    long long full = rate * 1000000;
    b->tokens += elapsed * rate;
    if (b->tokens > full) b->tokens = full;
    long long each = b->tokens / 1000000 / copies;
    if (each > want) each = want;
    b->tokens -= each * copies * 1000000;
    return each;
}

/* The server's one bucket, at the current repl-catchup-max-mib-per-sec. */
long long catchupAllowance(long long want, int copies, long long now_us) {
    static catchupBucket bucket;
    return catchupBucketTake(&bucket, (long long)server.repl_catchup_max_mib_per_sec * 1024 * 1024, want, copies, now_us);
}

typedef struct catchupGroup {
    char replid[CONFIG_RUN_ID_SIZE + 1];
    long long start;      /* offset the waiters asked for */
    long long cursor;     /* offset of the next byte to send */
    long long created_us; /* starts at created_us + repl-catchup-delay-ms, read each step until it starts */
    long long ping_us;    /* last keepalive newline, while the group waits */
    long long low_gap;    /* smallest gap to the backlog seen since the start */
    long long low_us;     /* when low_gap was set, or the last step before the backlog moved past it */
    long long low_start;  /* backlog start when low_gap was set */
    int started;
    long long buf_pos, buf_len; /* unsent bytes are buf[buf_pos..buf_len), starting at cursor */
    char buf[CATCHUP_CHUNK];
    uint64_t *ids;
    /* replicationGetReplicaName() at the join, the name the decide step found the hold under. Asked again
     * later it can differ, such as "client id #N" once the socket is reset. */
    sds *names;
    /* Per waiter, once the group has started: output queued after the last step's writes, and when the
     * queue last went down. A waiter is not in server.replicas, so this is its repl-timeout. */
    long long *queued;
    long long *read_us;
    int n;
} catchupGroup;

/* The catchupOps the server uses. Each returns -1, or does nothing, once the client is gone. */

static long long serverBacklogStart(void) {
    return server.repl_backlog ? server.repl_backlog->offset : 0;
}

/* The spill to the suffix file runs on a background thread, so the file can end short of the backlog
 * start for a moment: those bytes are on their way, not missing. */
static long long serverRead(const char *replid, long long off, char *buf, long long len) {
    long long got = replSuffixRead(replid, off, buf, len);
    if (got == 0 && off < serverBacklogStart() && replSuffixAwaitingSpill(replid, off)) return CATCHUP_READ_WAIT;
    return got;
}

static void serverPin(long long from, long long to) {
    if (from < 0) {
        replSuffixPinMin(to);
    } else if (to < 0) {
        replSuffixUnpin(from);
    } else {
        replSuffixPinAdvance(from, to);
    }
}

static int serverWrite(uint64_t id, const char *buf, long long len) {
    client *c = lookupClientByID(id);
    if (!c || c->flag.close_asap) return -1;
    addReplyProto(c, buf, len);
    return 0;
}

/* Counts the static reply buffer too: getClientOutputBufferMemoryUsage() leaves it out, and the
 * handoff must not happen while it still holds gap bytes. */
static long long serverPending(uint64_t id) {
    client *c = lookupClientByID(id);
    if (!c || c->flag.close_asap) return -1;
    return getClientOutputBufferMemoryUsage(c) + c->bufpos;
}

static void serverDrop(uint64_t id) {
    client *c = lookupClientByID(id);
    if (c) freeClientAsync(c);
}

static int serverAccept(uint64_t id) {
    client *c = lookupClientByID(id);
    if (!c || c->flag.close_asap) return -1;
    char buf[128];
    int len;
    if (c->repl_data->replica_capa & REPLICA_CAPA_PSYNC2) {
        len = snprintf(buf, sizeof(buf), "+CONTINUE %s\r\n", server.replid);
    } else {
        len = snprintf(buf, sizeof(buf), "+CONTINUE\r\n");
    }
    addReplyProto(c, buf, len);
    return 0;
}

/* The replica-online steps of a partial resync, for a client whose gap has been sent and drained. A step
 * added to the ONLINE block of primaryTryPartialResynchronization() belongs here too. */
static void serverDone(uint64_t id, const char *name, long long off) {
    client *c = lookupClientByID(id);
    if (!c) return;
    waitForClientIO(c);
    c->repl_data->repl_catchup = 0;
    c->flag.replica = 1;
    c->repl_data->repl_state = REPLICA_STATE_ONLINE;
    replicationCacheReplicaPeerIp(c);
    c->repl_data->repl_ack_time = server.unixtime;
    c->repl_data->repl_start_cmd_stream_on_ack = 0;
    listAddNodeTail(server.replicas, c);
    replHoldRemove(name);
    serverLog(LL_NOTICE, "Disk catch-up for replica %s finished; attaching backlog at offset %lld.", name, off);
    addReplyReplicationBacklog(c, off);
    refreshGoodReplicasCount();
    moduleFireServerEvent(VALKEYMODULE_EVENT_REPLICA_CHANGE, VALKEYMODULE_SUBEVENT_REPLICA_CHANGE_ONLINE, NULL);
}

catchupFanoutOps catchupOps = {serverRead, serverAccept, serverDone, serverWrite, serverPending,
                               serverDrop, catchupAllowance, serverBacklogStart, serverPin, replHoldsAwaited};
catchupFanoutStats catchupStats;
static list *groups;
/* Keyed by the name a replica joined with, as holds are; a shared or stale name costs one extra full sync. */
static list *dropped;

#define CATCHUP_DROPPED_MAX 128

static void groupFree(void *p) {
    catchupGroup *g = p;
    catchupOps.pin(g->cursor, -1);
    for (int i = 0; i < g->n; i++) sdsfree(g->names[i]);
    zfree(g->ids);
    zfree(g->names);
    zfree(g->queued);
    zfree(g->read_us);
    zfree(g);
}

/* True once per drop: removes name from the dropped list if it is there. */
static int takeDropped(const char *name) {
    if (!dropped) return 0;
    listIter li;
    listNode *ln;
    listRewind(dropped, &li);
    while ((ln = listNext(&li))) {
        if (!strcmp(listNodeValue(ln), name)) {
            listDelNode(dropped, ln);
            return 1;
        }
    }
    return 0;
}

void catchupFanoutForgetDropped(const char *name) {
    takeDropped(name);
}

int catchupFanoutJoin(uint64_t id, const char *name, const char *replid, long long start, long long now_us) {
    if (!catchupOps.read) return C_ERR;
    if (takeDropped(name)) return C_ERR;
    if (!groups) {
        groups = listCreate();
        listSetFreeMethod(groups, groupFree);
    }
    catchupGroup *g = NULL;
    listIter li;
    listNode *ln;
    listRewind(groups, &li);
    while ((ln = listNext(&li))) {
        catchupGroup *cur = listNodeValue(ln);
        if (!cur->started && cur->start == start && !strcmp(cur->replid, replid)) {
            g = cur;
            catchupStats.waiters_coalesced++;
            break;
        }
    }
    if (!g) {
        g = zcalloc(sizeof(*g));
        valkey_strlcpy(g->replid, replid, sizeof(g->replid));
        g->start = g->cursor = start;
        g->created_us = g->ping_us = now_us;
        g->low_gap = LLONG_MAX;
        catchupOps.pin(-1, start);
        listAddNodeTail(groups, g);
    }
    g->ids = zrealloc(g->ids, sizeof(uint64_t) * (g->n + 1));
    g->names = zrealloc(g->names, sizeof(sds) * (g->n + 1));
    g->queued = zrealloc(g->queued, sizeof(long long) * (g->n + 1));
    g->read_us = zrealloc(g->read_us, sizeof(long long) * (g->n + 1));
    g->queued[g->n] = g->read_us[g->n] = 0;
    g->ids[g->n] = id;
    g->names[g->n++] = sdsnew(name);
    return C_OK;
}

int catchupFanoutServe(client *c, long long offset) {
    if (c->repl_data->associated_rdb_client_id) return C_ERR;
    if (catchupFanoutJoin(c->id, replicationGetReplicaName(c), objectGetVal(c->argv[1]), offset, getMonotonicUs()) !=
        C_OK)
        return C_ERR;
    c->repl_data->repl_catchup = 1;
    removeClientFromMemUsageBucket(c, 0);
    serverLog(LL_NOTICE, "Disk catch-up for replica %s starting at offset %lld.", replicationGetReplicaName(c), offset);
    return C_OK;
}

/* Forgets waiter i without closing it. The last waiter takes its slot, so loops do not advance i. */
static void removeWaiter(catchupGroup *g, int i) {
    sdsfree(g->names[i]);
    g->n--;
    g->ids[i] = g->ids[g->n];
    g->names[i] = g->names[g->n];
    g->queued[i] = g->queued[g->n];
    g->read_us[i] = g->read_us[g->n];
}

static void markDropped(const char *name) {
    if (!dropped) {
        dropped = listCreate();
        listSetFreeMethod(dropped, sdsfreeVoid);
    }
    if (listLength(dropped) >= CATCHUP_DROPPED_MAX) listDelNode(dropped, listFirst(dropped));
    listAddNodeTail(dropped, sdsnew(name));
    catchupStats.fallbacks++;
}

void catchupFanoutMarkDropped(uint64_t id) {
    if (!groups) return;
    listIter li;
    listNode *ln;
    listRewind(groups, &li);
    while ((ln = listNext(&li))) {
        catchupGroup *g = listNodeValue(ln);
        for (int i = 0; i < g->n; i++) {
            if (g->ids[i] == id) {
                markDropped(g->names[i]);
                return;
            }
        }
    }
}

/* Closes waiter i and remembers its name, so its reconnect takes a full sync instead of a new group. */
static void dropWaiter(catchupGroup *g, int i) {
    markDropped(g->names[i]);
    catchupOps.drop(g->ids[i]);
    removeWaiter(g, i);
}

/* Until +CONTINUE the replica is still reading the PSYNC reply, where a bare newline resets its
 * repl-timeout and is not part of the replication stream. replicationCron sends the same newline to
 * pre-sync replicas, but only those in server.replicas, which waiters join at the handoff, so this
 * group keeps its own once-a-second timer. Returns 0 once every waiter has gone. */
static int groupKeepAlive(catchupGroup *g, long long now_us) {
    if (now_us - g->ping_us < 1000000) return g->n > 0;
    g->ping_us = now_us;
    for (int i = 0; i < g->n;) {
        if (catchupOps.write(g->ids[i], "\n", 1) < 0) {
            removeWaiter(g, i);
            continue;
        }
        i++;
    }
    return g->n > 0;
}

/* Sends +CONTINUE to every waiter. Returns 0 if none is left. */
static int groupAccept(catchupGroup *g, long long now_us) {
    for (int i = 0; i < g->n;) {
        if (catchupOps.accept(g->ids[i]) < 0) {
            removeWaiter(g, i);
            continue;
        }
        g->read_us[i] = now_us;
        i++;
    }
    return g->n > 0;
}

/* Forgets waiters that are gone, and drops those CATCHUP_SLOW_BYTES behind or that read nothing for
 * repl-timeout. Returns the smallest output still queued for one of the rest, LLONG_MAX if none is left. */
static long long groupPrune(catchupGroup *g, long long now_us) {
    long long fastest = LLONG_MAX;
    for (int i = 0; i < g->n;) {
        long long p = catchupOps.pending(g->ids[i]);
        if (p < 0) {
            removeWaiter(g, i);
            continue;
        }
        if (p == 0 || p < g->queued[i]) g->read_us[i] = now_us;
        g->queued[i] = p;
        if (now_us - g->read_us[i] > server.repl_timeout * 1000000LL) {
            serverLog(LL_WARNING,
                      "Replica %s read none of its disk catch-up for repl-timeout (%d s) and falls back to a full sync.",
                      g->names[i], server.repl_timeout);
            dropWaiter(g, i);
            continue;
        }
        if (p > CATCHUP_SLOW_BYTES) {
            serverLog(LL_WARNING,
                      "Replica %s fell %d MiB behind the others in its disk catch-up and falls back to a full sync.",
                      g->names[i], CATCHUP_SLOW_BYTES / (1024 * 1024));
            dropWaiter(g, i);
            continue;
        }
        if (p < fastest) fastest = p;
        i++;
    }
    return fastest;
}

/* Fills buf from the cursor if it is empty: buf_len 0 means the backlog has the rest. Returns 0 after a
 * read error, having dropped every waiter. A read of 0 short of the backlog start is one: bytes are missing.
 * Returns -1 if the bytes are not in the suffix file yet. */
static int groupRefill(catchupGroup *g) {
    if (g->buf_pos < g->buf_len) return 1;
    long long got = catchupOps.read(g->replid, g->cursor, g->buf, CATCHUP_CHUNK);
    if (got == CATCHUP_READ_WAIT) return -1;
    if (got < 0 || (got == 0 && g->cursor < catchupOps.backlog_start())) {
        serverLog(LL_WARNING, "Disk catch-up read failed at offset %lld; its %d replica(s) fall back to a full sync.",
                  g->cursor, g->n);
        while (g->n) dropWaiter(g, 0);
        return 0;
    }
    catchupStats.disk_bytes_read += got;
    g->buf_pos = 0;
    g->buf_len = got;
    return 1;
}

/* Hands every waiter whose reply buffer is empty to the live stream at the cursor; a replica client
 * must start with an empty reply buffer. Returns 0 once all have gone. */
static int groupHandoff(catchupGroup *g) {
    for (int i = 0; i < g->n;) {
        if (catchupOps.pending(g->ids[i]) > 0) {
            i++;
            continue;
        }
        catchupOps.done(g->ids[i], g->names[i], g->cursor);
        removeWaiter(g, i);
    }
    return g->n > 0;
}

/* Writes the next part of buf to every waiter, as much as the cap allows. Returns the bytes each got. */
static long long groupSend(catchupGroup *g, long long now_us) {
    /* Bytes the cap holds back stay in buf, so each suffix byte is read once. */
    long long n = catchupOps.allow(g->buf_len - g->buf_pos, g->n, now_us);
    if (n == 0) return 0;
    for (int i = 0; i < g->n;) {
        if (catchupOps.write(g->ids[i], g->buf + g->buf_pos, n) < 0) {
            removeWaiter(g, i);
            continue;
        }
        catchupStats.bytes_sent += n;
        g->queued[i] += n;
        i++;
    }
    g->buf_pos += n;
    catchupOps.pin(g->cursor, g->cursor + n);
    g->cursor += n;
    return n;
}

/* Drops every waiter once the gap to the backlog has set no new low for CATCHUP_STALL_US while the primary
 * writes past the backlog: it writes faster than the group is sent or read, so the group would never reach
 * the backlog. Until the backlog start moves the gap cannot grow, so the clock waits; a waiter that stopped
 * reading is timed out on its own in groupPrune. Returns 1 if it did. */
static int groupStalled(catchupGroup *g, long long now_us) {
    long long start = catchupOps.backlog_start();
    long long gap = start - g->cursor;
    if (gap <= 0 || gap < g->low_gap) {
        g->low_gap = gap;
        g->low_start = start;
        g->low_us = now_us;
        return 0;
    }
    if (start == g->low_start) {
        g->low_us = now_us;
        return 0;
    }
    if (now_us - g->low_us < CATCHUP_STALL_US) return 0;
    serverLog(LL_WARNING,
              "Disk catch-up from offset %lld has not gained on the backlog for %lld s of writes (%lld bytes "
              "behind); its %d replica(s) fall back to a full sync. The primary writes faster than the catch-up "
              "is sent or read.",
              g->start, CATCHUP_STALL_US / 1000000, gap, g->n);
    catchupStats.stalls++;
    while (g->n) dropWaiter(g, 0);
    return 1;
}

/* Sends at most CATCHUP_HIGH_WATER bytes of the gap and adds them to *sent; a read that waits on the spill
 * counts as one byte, so the caller comes back for it. Returns 0 once the group is finished. */
static int groupStep(catchupGroup *g, long long now_us, long long *sent) {
    if (groupStalled(g, now_us)) return 0;
    long long limit = *sent + CATCHUP_HIGH_WATER;
    while (*sent < limit) {
        long long fastest = groupPrune(g, now_us);
        if (g->n == 0) return 0;
        /* The group moves at its fastest waiter's pace; the slow ones queue up until dropped. */
        if (fastest >= CATCHUP_HIGH_WATER) return 1;
        int filled = groupRefill(g);
        if (filled < 0) *sent += 1;
        if (filled <= 0) return -filled;
        if (g->buf_len == 0) return groupHandoff(g);
        long long n = groupSend(g, now_us);
        if (n == 0) return 1;
        *sent += n;
    }
    return 1;
}

int catchupFanoutStep(long long now_us) {
    if (!groups) return 0;
    long long sent = 0;
    listIter li;
    listNode *ln;
    listRewind(groups, &li);
    while ((ln = listNext(&li))) {
        catchupGroup *g = listNodeValue(ln);
        int alive;
        /* Only a group that has not started may wait: a keepalive newline after +CONTINUE corrupts the stream. */
        if (!g->started && now_us < g->created_us + server.repl_catchup_delay_ms * 1000LL &&
            catchupOps.awaited(g->start, g->names[0]) > 0) {
            alive = groupKeepAlive(g, now_us);
        } else if (!g->started) {
            g->started = 1;
            alive = groupAccept(g, now_us);
            if (alive) catchupStats.groups++;
            alive = alive && groupStep(g, now_us, &sent);
        } else {
            alive = groupStep(g, now_us, &sent);
        }
        if (!alive) listDelNode(groups, ln);
    }
    /* The first group in the list takes whatever the cap has, so rotate or the later groups starve. */
    if (listLength(groups) > 1) listRotateHeadToTail(groups);
    return sent > 0;
}

void catchupFanoutDropAll(int remove_holds) {
    if (groups) {
        long long closed = 0;
        listIter li;
        listNode *ln;
        listRewind(groups, &li);
        while ((ln = listNext(&li))) {
            catchupGroup *g = listNodeValue(ln);
            for (int i = 0; i < g->n; i++) {
                if (remove_holds) replHoldRemove(g->names[i]);
                catchupOps.drop(g->ids[i]);
            }
            closed += g->n;
        }
        listEmpty(groups);
        catchupStats.fallbacks += closed;
        if (closed)
            serverLog(LL_NOTICE,
                      "Closed %lld replica(s) catching up from disk: the backlog or the suffix file was freed, or "
                      "the replicas were disconnected.",
                      closed);
    }
    if (dropped) listEmpty(dropped);
}

void catchupFanoutReset(void) {
    if (groups) listEmpty(groups);
    if (dropped) listEmpty(dropped);
    memset(&catchupStats, 0, sizeof(catchupStats));
}

int catchupFanoutHasWaiter(uint64_t id) {
    if (!groups) return 0;
    listIter li;
    listNode *ln;
    listRewind(groups, &li);
    while ((ln = listNext(&li))) {
        catchupGroup *g = listNodeValue(ln);
        for (int i = 0; i < g->n; i++)
            if (g->ids[i] == id) return 1;
    }
    return 0;
}

int catchupFanoutHasName(const char *name) {
    if (!groups) return 0;
    listIter li;
    listNode *ln;
    listRewind(groups, &li);
    while ((ln = listNext(&li))) {
        catchupGroup *g = listNodeValue(ln);
        for (int i = 0; i < g->n; i++)
            if (!strcmp(g->names[i], name)) return 1;
    }
    return 0;
}

unsigned long catchupFanoutGroupCount(void) {
    return groups ? listLength(groups) : 0;
}

size_t catchupFanoutOutputBytes(void) {
    if (!groups) return 0;
    size_t total = 0;
    listIter li;
    listNode *ln;
    listRewind(groups, &li);
    while ((ln = listNext(&li))) {
        catchupGroup *g = listNodeValue(ln);
        for (int i = 0; i < g->n; i++) {
            client *c = lookupClientByID(g->ids[i]);
            if (c) total += getClientOutputBufferMemoryUsage(c);
        }
    }
    return total;
}
