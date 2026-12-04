#include "server.h"
#include "module.h"
#include "repl_fanout.h"

/* Grants up to want bytes at rate bytes/s, bursting at most one second of rate. Rate 0 is unlimited. */
long long catchupBucketTake(catchupBucket *b, long long rate, long long want, long long now_us) {
    if (rate <= 0) return want;
    long long elapsed = now_us - b->last_us;
    if (elapsed < 0) elapsed = 0;
    b->last_us = now_us;
    b->tokens += elapsed >= 1000000 ? rate : elapsed * rate / 1000000;
    if (b->tokens > rate) b->tokens = rate;
    long long got = want < b->tokens ? want : b->tokens;
    b->tokens -= got;
    return got;
}

long long catchupAllowance(long long want) {
    static catchupBucket bucket;
    return catchupBucketTake(&bucket, (long long)server.repl_catchup_max_mbps * 1024 * 1024, want, ustime());
}

typedef struct catchupGroup {
    char replid[CONFIG_RUN_ID_SIZE + 1];
    long long start;
    long long cursor;
    long long ready_us;
    int started;
    long long buf_pos, buf_len; /* unsent bytes are buf[buf_pos..buf_len), starting at cursor */
    char buf[CATCHUP_CHUNK];
    uint64_t *ids;
    sds *names;
    int n;
} catchupGroup;

static int serverWrite(uint64_t id, const char *buf, long long len) {
    client *c = lookupClientByID(id);
    if (!c || c->flag.close_asap) return -1;
    addReplyProto(c, buf, len);
    return 0;
}

static long long serverPending(uint64_t id) {
    client *c = lookupClientByID(id);
    if (!c || c->flag.close_asap) return -1;
    return getClientOutputBufferMemoryUsage(c) + c->bufpos;
}

static void serverDrop(uint64_t id) {
    client *c = lookupClientByID(id);
    if (c) freeClientAsync(c);
}

static void serverDone(uint64_t id, long long off) {
    client *c = lookupClientByID(id);
    if (!c) return;
    waitForClientIO(c);
    c->flag.replica = 1;
    c->repl_data->repl_state = REPLICA_STATE_ONLINE;
    c->repl_data->repl_ack_time = server.unixtime;
    c->repl_data->repl_start_cmd_stream_on_ack = 0;
    listAddNodeTail(server.replicas, c);
    addReplyReplicationBacklog(c, off);
    refreshGoodReplicasCount();
    moduleFireServerEvent(VALKEYMODULE_EVENT_REPLICA_CHANGE, VALKEYMODULE_SUBEVENT_REPLICA_CHANGE_ONLINE, NULL);
}

catchupFanoutOps catchupOps = {NULL, serverDone, serverWrite, serverPending, serverDrop, catchupAllowance};
catchupFanoutStats catchupStats;
static list *groups;
static list *dropped;

#define CATCHUP_DROPPED_MAX 128

static void groupFree(void *p) {
    catchupGroup *g = p;
    for (int i = 0; i < g->n; i++) sdsfree(g->names[i]);
    zfree(g->ids);
    zfree(g->names);
    zfree(g);
}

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
        g->ready_us = now_us + (long long)server.repl_catchup_delay_ms * 1000;
        listAddNodeTail(groups, g);
    }
    g->ids = zrealloc(g->ids, sizeof(uint64_t) * (g->n + 1));
    g->names = zrealloc(g->names, sizeof(sds) * (g->n + 1));
    g->ids[g->n] = id;
    g->names[g->n++] = sdsnew(name);
    return C_OK;
}

int catchupFanoutServe(client *c, long long offset) {
    if (c->repl_data->associated_rdb_client_id) return C_ERR;
    if (catchupFanoutJoin(c->id, replicationGetReplicaName(c), objectGetVal(c->argv[1]), offset, ustime()) != C_OK) return C_ERR;
    char buf[128];
    int len;
    if (c->repl_data->replica_capa & REPLICA_CAPA_PSYNC2) {
        len = snprintf(buf, sizeof(buf), "+CONTINUE %s\r\n", server.replid);
    } else {
        len = snprintf(buf, sizeof(buf), "+CONTINUE\r\n");
    }
    addReplyProto(c, buf, len);
    return C_OK;
}

static void removeWaiter(catchupGroup *g, int i) {
    sdsfree(g->names[i]);
    g->n--;
    g->ids[i] = g->ids[g->n];
    g->names[i] = g->names[g->n];
}

/* Drops the waiter to FULL and remembers its name, so its reconnect is refused a new group. */
static void dropWaiter(catchupGroup *g, int i) {
    if (!dropped) {
        dropped = listCreate();
        listSetFreeMethod(dropped, sdsfreeVoid);
    }
    if (listLength(dropped) >= CATCHUP_DROPPED_MAX) listDelNode(dropped, listFirst(dropped));
    listAddNodeTail(dropped, sdsdup(g->names[i]));
    catchupOps.drop(g->ids[i]);
    catchupStats.fallbacks++;
    removeWaiter(g, i);
}

/* Sends at most CATCHUP_HIGH_WATER bytes. Returns 0 once the group is finished. */
static int groupStep(catchupGroup *g) {
    long long sent = 0;
    while (sent < CATCHUP_HIGH_WATER) {
        long long fastest = LLONG_MAX;
        for (int i = 0; i < g->n;) {
            long long p = catchupOps.pending(g->ids[i]);
            if (p < 0) {
                removeWaiter(g, i);
                continue;
            }
            if (p > CATCHUP_SLOW_BYTES) {
                dropWaiter(g, i);
                continue;
            }
            if (p < fastest) fastest = p;
            i++;
        }
        if (g->n == 0) return 0;
        /* The group moves at its fastest waiter's pace; the slow ones queue up until dropped. */
        if (fastest >= CATCHUP_HIGH_WATER) return 1;
        if (g->buf_pos == g->buf_len) {
            long long got = catchupOps.read(g->replid, g->cursor, g->buf, CATCHUP_CHUNK);
            if (got < 0) {
                while (g->n) dropWaiter(g, 0);
                return 0;
            }
            catchupStats.disk_bytes_read += got;
            g->buf_pos = 0;
            g->buf_len = got;
        }
        if (g->buf_len == 0) {
            /* A replica client must have an empty reply buffer, so a waiter goes live only once drained. */
            for (int i = 0; i < g->n;) {
                if (catchupOps.pending(g->ids[i]) > 0) {
                    i++;
                    continue;
                }
                catchupOps.done(g->ids[i], g->cursor);
                removeWaiter(g, i);
            }
            return g->n > 0;
        }
        /* Bytes the cap holds back stay in buf, so each suffix byte is read once. */
        long long n = catchupOps.allow((g->buf_len - g->buf_pos) * g->n) / g->n;
        if (n == 0) return 1;
        for (int i = 0; i < g->n;) {
            if (catchupOps.write(g->ids[i], g->buf + g->buf_pos, n) < 0) {
                removeWaiter(g, i);
                continue;
            }
            catchupStats.bytes_sent += n;
            i++;
        }
        g->buf_pos += n;
        g->cursor += n;
        sent += n;
    }
    return 1;
}

void catchupFanoutStep(long long now_us) {
    if (!groups) return;
    listIter li;
    listNode *ln;
    listRewind(groups, &li);
    while ((ln = listNext(&li))) {
        catchupGroup *g = listNodeValue(ln);
        if (now_us < g->ready_us) continue;
        if (!g->started) {
            g->started = 1;
            catchupStats.groups++;
        }
        if (!groupStep(g)) listDelNode(groups, ln);
    }
}

void catchupFanoutReset(void) {
    if (groups) listEmpty(groups);
    if (dropped) listEmpty(dropped);
    memset(&catchupStats, 0, sizeof(catchupStats));
}

unsigned long catchupFanoutWaiting(void) {
    return groups ? listLength(groups) : 0;
}
