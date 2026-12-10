/* Bounded peer range catch-up for replication. */
#include "server.h"
#include "repl_redirect.h"
#include "connection.h"
#include "repl_suffix.h"

#include <errno.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>

#define REPL_REDIRECT_MAX_HEADER 256

typedef struct replRedirectState {
    connection *conn;
    char peer[NET_HOST_PORT_STR_LEN];
    char replid[CONFIG_RUN_ID_SIZE + 1];
    long long end;
    long long payload_left;
    int retries;
    int auth_pending;
    int capability_pending;
    int connection_started;
    int header_done;
    time_t last_io;
    sds header;
} replRedirectState;

static replRedirectState redirect_state;

static int redirectHistoryValid(const char *replid, long long start, long long end) {
    if (start < 0 || end <= start) return 0;
    if (!strcasecmp(replid, server.replid)) return end <= server.primary_repl_offset + 1;
    return !strcasecmp(replid, server.replid2) && end - 1 <= server.second_replid_offset;
}

int replRedirectRecordAdvertisement(client *replica, const char *advertisement) {
    char replid[CONFIG_RUN_ID_SIZE + 1];
    long long start, end;
    int read_only;
    char extra;
    if (sscanf(advertisement, "%40[^,],%lld,%lld,%d%c", replid, &start, &end, &read_only, &extra) != 4 ||
        strlen(replid) != CONFIG_RUN_ID_SIZE || start < 0 || end < start || (read_only != 0 && read_only != 1))
        return C_ERR;

    if (end > start && !redirectHistoryValid(replid, start, end)) return C_ERR;
    memcpy(replica->repl_data->catchup_replid, replid, sizeof(replid));
    replica->repl_data->catchup_range_start = start;
    replica->repl_data->catchup_range_end = end;
    replica->repl_data->catchup_range_readonly = read_only;
    replica->repl_data->catchup_range_time = server.unixtime;
    return C_OK;
}

static int replRedirectSuffixBounds(const char *replid, long long *start, long long *end) {
    /* P2 spills the active replication history into the current-ID suffix. */
    if (!replid || strcasecmp(replid, server.replid)) return 0;
    long long base = replSuffixBaseOffset();
    long long length = replSuffixLength();
    if (base < 0 || length <= 0 || length > LLONG_MAX - base) return 0;
    long long limit = base + length;
    if (!replSuffixContains(replid, base) || !redirectHistoryValid(replid, base, limit)) return 0;
    *start = base;
    *end = limit;
    return 1;
}

sds replRedirectGetAdvertisement(void) {
    long long applied_offset = server.primary ? server.primary->repl_data->reploff : server.primary_repl_offset;
    long long end = applied_offset + 1;
    const char *replid = server.primary ? server.primary->repl_data->replid : server.replid;
    long long start = server.repl_backlog ? server.repl_backlog->offset : end;
    if (start > end) start = end;

    long long suffix_start, suffix_end;
    if (server.primary_host && server.repl_replica_ro && server.repl_backlog &&
        replRedirectSuffixBounds(replid, &suffix_start, &suffix_end) &&
        suffix_start < start && suffix_end >= server.repl_backlog->offset &&
        redirectHistoryValid(replid, suffix_start, end)) {
        start = suffix_start;
    }

    return sdscatprintf(sdsempty(), "%s,%lld,%lld,%d", replid, start, end, server.repl_replica_ro);
}

static int replicaPeerAddress(client *replica, char *peer, size_t peer_len) {
    char ip[NET_HOST_STR_LEN];
    const char *addr = replica->repl_data->replica_addr;
    if (!addr && connAddrPeerName(replica->conn, ip, sizeof(ip), NULL) == -1) return C_ERR;
    if (!addr) addr = ip;
    int n;
    if (strchr(addr, ':') && addr[0] != '[')
        n = snprintf(peer, peer_len, "[%s]:%d", addr, replica->repl_data->replica_listening_port);
    else
        n = snprintf(peer, peer_len, "%s:%d", addr, replica->repl_data->replica_listening_port);
    return n > 0 && (size_t)n < peer_len && replica->repl_data->replica_listening_port > 0 ? C_OK : C_ERR;
}

int replRedirectPeerAvailable(const char *replid, long long start, char *peer, size_t peer_len, long long *end) {
    if (server.cluster_enabled || !server.replicas || start < 0) return 0;
    listIter li;
    listNode *ln;
    listRewind(server.replicas, &li);
    while ((ln = listNext(&li))) {
        client *replica = listNodeValue(ln);
        ClientReplicationData *rd = replica->repl_data;
        if (!(rd->replica_capa & REPLICA_CAPA_CATCHUP_REDIRECT) || !rd->catchup_range_readonly ||
            server.unixtime - rd->catchup_range_time > 3 || strcasecmp(rd->catchup_replid, replid) ||
            rd->catchup_range_start > start || rd->catchup_range_end <= start)
            continue;
        if (!redirectHistoryValid(replid, start, rd->catchup_range_end)) {
            continue;
        }
        if (replicaPeerAddress(replica, peer, peer_len) == C_ERR) continue;
        *end = rd->catchup_range_end;
        return 1;
    }
    return 0;
}

int replRedirectEmitReply(client *c, const char *replid, const char *peer, long long start, long long end) {
    char buf[512];
    int len = snprintf(buf, sizeof(buf), "+REDIRECT %s %s %lld %lld\r\n", replid, peer, start, end);
    if (len <= 0 || (size_t)len >= sizeof(buf) || connWrite(c->conn, buf, len) != len) {
        freeClientAsync(c);
        return C_ERR;
    }
    return C_OK;
}

/* Read a complete bounded range from the in-memory replication buffer. */
static int replRedirectReadMemoryRange(const char *replid, long long start, long long end, sds *range) {
    replBacklog *backlog = server.repl_backlog;
    if (!backlog || start < backlog->offset || end > backlog->offset + backlog->histlen ||
        !redirectHistoryValid(replid, start, end))
        return C_ERR;

    long long cursor = start;
    listIter li;
    listNode *ln;
    listRewind(server.repl_buffer_blocks, &li);
    while (cursor < end && (ln = listNext(&li))) {
        replBufBlock *block = listNodeValue(ln);
        long long block_end = block->repl_offset + block->used;
        if (block_end <= cursor) continue;
        if (block->repl_offset > cursor) return C_ERR;
        size_t pos = (size_t)(cursor - block->repl_offset);
        size_t take = (size_t)min((long long)(block->used - pos), end - cursor);
        *range = sdscatlen(*range, block->buf + pos, take);
        cursor += take;
    }
    return cursor == end ? C_OK : C_ERR;
}

/* Read a complete suffix range, failing on EOF or any unavailable byte. */
static int replRedirectReadSuffixRange(const char *replid, long long start, long long end, sds *range) {
    char buf[PROTO_IOBUF_LEN];
    long long cursor = start;
    while (cursor < end) {
        long long want = min(end - cursor, (long long)sizeof(buf));
        long long nread = replSuffixRead(replid, cursor, buf, want);
        if (nread <= 0) return C_ERR;
        *range = sdscatlen(*range, buf, nread);
        cursor += nread;
    }
    return C_OK;
}

/* Return exactly [start,end) for replid, or NULL if no source covers every byte. */
static sds replRedirectReadRange(const char *replid, long long start, long long end) {
    long long applied_offset = server.primary ? server.primary->repl_data->reploff : server.primary_repl_offset;
    if (server.cluster_enabled || !server.primary_host || !server.repl_replica_ro ||
        !redirectHistoryValid(replid, start, end) || end > applied_offset + 1)
        return NULL;

    long long memory_start = server.repl_backlog ? server.repl_backlog->offset : end;
    long long cursor = start;
    sds range = sdsempty();

    if (cursor < memory_start) {
        long long suffix_start, suffix_end;
        long long suffix_limit = min(end, memory_start);
        if (!replRedirectSuffixBounds(replid, &suffix_start, &suffix_end) ||
            suffix_start > cursor || suffix_end < suffix_limit ||
            !redirectHistoryValid(replid, cursor, suffix_limit) ||
            replRedirectReadSuffixRange(replid, cursor, suffix_limit, &range) == C_ERR)
            goto unavailable;
        cursor = suffix_limit;
    }

    if (cursor < end && replRedirectReadMemoryRange(replid, cursor, end, &range) == C_ERR)
        goto unavailable;
    return range;

unavailable:
    sdsfree(range);
    return NULL;
}

int replRedirectServeRequest(client *c, const char *request) {
    char replid[CONFIG_RUN_ID_SIZE + 1];
    long long start, end;
    char extra;
    if (server.cluster_enabled || !server.primary_host || !server.repl_replica_ro ||
        !(c->repl_data->replica_capa & REPLICA_CAPA_CATCHUP_REDIRECT) ||
        sscanf(request, "%40[^,],%lld,%lld%c", replid, &start, &end, &extra) != 3 ||
        strlen(replid) != CONFIG_RUN_ID_SIZE || end <= start)
        return C_ERR;

    sds payload = replRedirectReadRange(replid, start, end);
    if (!payload) return C_ERR;
    sds frame = sdscatprintf(sdsempty(), "RANGE %s %lld %lld %lld\r\n", replid, start, end,
                             (long long)sdslen(payload));
    frame = sdscatsds(frame, payload);
    sdsfree(payload);
    addReplySds(c, frame);
    return C_OK;
}

static void redirectPeerEvent(connection *conn);

static int redirectSendRangeRequest(void) {
    char start[32], end[32];
    snprintf(start, sizeof(start), "%lld", server.cached_primary->repl_data->reploff + 1);
    snprintf(end, sizeof(end), "%lld", redirect_state.end);
    sds request = sdscatprintf(sdsempty(), "%s,%s,%s", redirect_state.replid, start, end);
    char *argv[] = {"REPLCONF", "catchup-range", request};
    size_t lens[] = {8, 13, sdslen(request)};
    sds err = sendCommandArgv(redirect_state.conn, 3, argv, lens);
    sdsfree(request);
    if (err) {
        sdsfree(err);
        return C_ERR;
    }
    redirect_state.header = sdsempty();
    redirect_state.header_done = 0;
    redirect_state.payload_left = -1;
    return C_OK;
}

static int redirectSendCapability(void) {
    sds err = sendCommand(redirect_state.conn, "REPLCONF", "capa", REPLICA_CAPA_CATCHUP_REDIRECT_STR, NULL);
    if (err) {
        sdsfree(err);
        return C_ERR;
    }
    redirect_state.capability_pending = 1;
    return C_OK;
}

static void redirectClosePeer(void) {
    if (!redirect_state.conn) return;
    connSetReadHandler(redirect_state.conn, NULL);
    connClose(redirect_state.conn);
    redirect_state.conn = NULL;
}

static void redirectReset(void) {
    redirectClosePeer();
    if (redirect_state.header) sdsfree(redirect_state.header);
    memset(&redirect_state, 0, sizeof(redirect_state));
}

static int redirectConnectPeer(void) {
    char host[NET_HOST_STR_LEN];
    char *portstr;
    int port;
    valkey_strlcpy(host, redirect_state.peer, sizeof(host));
    if (host[0] == '[') {
        char *endbracket = strchr(host, ']');
        if (!endbracket || endbracket[1] != ':') return C_ERR;
        *endbracket = '\0';
        memmove(host, host + 1, strlen(host));
        portstr = endbracket + 2;
    } else {
        portstr = strrchr(host, ':');
        if (!portstr) return C_ERR;
        *portstr++ = '\0';
    }
    char *endptr;
    long parsed = strtol(portstr, &endptr, 10);
    if (*endptr || parsed < 1 || parsed > 65535) return C_ERR;
    port = parsed;
    if (redirect_state.header) sdsfree(redirect_state.header);
    redirect_state.header = NULL;
    redirect_state.header_done = 0;
    redirect_state.auth_pending = 0;
    redirect_state.capability_pending = 0;
    redirect_state.connection_started = 0;
    redirect_state.payload_left = 0;
    redirect_state.conn = connCreate(connTypeOfReplication());
    if (connConnect(redirect_state.conn, host, port, server.bind_source_addr, server.repl_mptcp,
                    redirectPeerEvent) == C_ERR) {
        redirectClosePeer();
        return C_ERR;
    }
    return C_OK;
}

static void redirectFallbackOrRetry(void) {
    client *primary = server.cached_primary;
    if (primary) {
        sdsclear(primary->querybuf);
        primary->qb_pos = 0;
        primary->repl_data->repl_applied = 0;
        primary->repl_data->read_reploff = primary->repl_data->reploff;
        if (primary->flag.multi) discardTransaction(primary);
        resetClient(primary);
        primary->reqtype = 0;
        primary->multibulklen = 0;
        primary->bulklen = -1;
        discardCommandQueue(primary);
    }
    redirectClosePeer();
    if (redirect_state.retries++ == 0 && primary) {
        serverLog(LL_NOTICE, "Peer catch-up failed; retrying from offset %lld",
                  primary->repl_data->reploff + 1);
        if (redirectConnectPeer() == C_OK) return;
    }

    serverLog(LL_NOTICE, "Peer catch-up failed twice; falling back to full resynchronization");
    redirectReset();
    replicationDiscardCachedPrimary();
    server.repl_state = REPL_STATE_CONNECT;
}

static int redirectApplyBytes(const char *buf, size_t len) {
    client *primary = server.cached_primary;
    if (!primary || !primary->flag.primary) return C_ERR;
    primary->querybuf = sdscatlen(primary->querybuf, buf, len);
    primary->repl_data->read_reploff += len;
    server.stat_net_repl_input_bytes += len;
    connection *cached_conn = primary->conn;
    primary->conn = NULL; /* The cached client is parsed through Valkey's normal replication path. */
    int result = processInputBuffer(primary);
    if (result == C_OK) {
        trimCommandQueue(primary);
        beforeNextClient(primary);
    }
    primary->conn = cached_conn;
    return result;
}

static int redirectParseHeader(void) {
    char replid[CONFIG_RUN_ID_SIZE + 1];
    long long start, end, length;
    char extra;
    size_t header_len = sdslen(redirect_state.header);
    if (header_len < 2) return C_ERR;
    redirect_state.header[header_len - 2] = '\0';
    if (sscanf(redirect_state.header, "RANGE %40s %lld %lld %lld %c", replid, &start, &end, &length, &extra) != 4 ||
        strcasecmp(replid, redirect_state.replid) || start != server.cached_primary->repl_data->reploff + 1 ||
        end != redirect_state.end || length != end - start || length <= 0)
        return C_ERR;
    redirect_state.payload_left = length;
    redirect_state.header_done = 1;
    return C_OK;
}

static void redirectPeerEvent(connection *conn) {
    if (connGetState(conn) != CONN_STATE_CONNECTED) {
        redirectFallbackOrRetry();
        return;
    }

    if (!redirect_state.connection_started) {
        if (connSetReadHandler(conn, redirectPeerEvent) == C_ERR) {
            redirectFallbackOrRetry();
            return;
        }
        redirect_state.connection_started = 1;
        if (server.primary_auth) {
            char *argv[3] = {"AUTH", NULL, NULL};
            size_t lens[3] = {4, 0, sdslen(server.primary_auth)};
            int argc = 2;
            if (server.primary_user) {
                argv[1] = server.primary_user;
                lens[1] = strlen(server.primary_user);
                argv[2] = server.primary_auth;
                argc = 3;
            } else {
                argv[1] = server.primary_auth;
            }
            sds err = sendCommandArgv(conn, argc, argv, lens);
            if (err) {
                sdsfree(err);
                redirectFallbackOrRetry();
                return;
            }
            redirect_state.auth_pending = 1;
        } else if (redirectSendCapability() == C_ERR) {
            redirectFallbackOrRetry();
            return;
        }
        return;
    }

    if (redirect_state.auth_pending) {
        sds reply = receiveSynchronousResponse(conn);
        if (!reply) return;
        redirect_state.auth_pending = 0;
        if (reply[0] != '+') {
            sdsfree(reply);
            redirectFallbackOrRetry();
            return;
        }
        sdsfree(reply);
        if (redirectSendCapability() == C_ERR) redirectFallbackOrRetry();
        return;
    }

    if (redirect_state.capability_pending) {
        sds reply = receiveSynchronousResponse(conn);
        if (!reply) return;
        redirect_state.capability_pending = 0;
        if (reply[0] != '+') {
            sdsfree(reply);
            redirectFallbackOrRetry();
            return;
        }
        sdsfree(reply);
        if (redirectSendRangeRequest() == C_ERR) redirectFallbackOrRetry();
        return;
    }

    if (redirect_state.payload_left == -1) {
        /* Read a single byte at a time so the frame header cannot consume payload bytes. */
        char ch;
        int nread = connRead(conn, &ch, 1);
        if (nread <= 0) {
            if (connGetState(conn) == CONN_STATE_CONNECTED) return;
            redirectFallbackOrRetry();
            return;
        }
        redirect_state.last_io = server.unixtime;
        redirect_state.header = sdscatlen(redirect_state.header, &ch, 1);
        if (sdslen(redirect_state.header) > REPL_REDIRECT_MAX_HEADER) {
            redirectFallbackOrRetry();
            return;
        }
        if (sdslen(redirect_state.header) >= 2 &&
            !memcmp(redirect_state.header + sdslen(redirect_state.header) - 2, "\r\n", 2) &&
            redirectParseHeader() == C_ERR) {
            redirectFallbackOrRetry();
        }
        return;
    }

    if (redirect_state.payload_left > 0) {
        char buf[PROTO_IOBUF_LEN];
        size_t want = (size_t)min(redirect_state.payload_left, (long long)sizeof(buf));
        int nread = connRead(conn, buf, want);
        if (nread <= 0) {
            if (connGetState(conn) == CONN_STATE_CONNECTED) return;
            redirectFallbackOrRetry();
            return;
        }
        redirect_state.last_io = server.unixtime;
        if (redirectApplyBytes(buf, nread) == C_ERR ||
            server.cached_primary->repl_data->reploff > redirect_state.end - 1) {
            redirectFallbackOrRetry();
            return;
        }
        redirect_state.payload_left -= nread;
        if (redirect_state.payload_left == 0) {
            client *primary = server.cached_primary;
            if (primary->repl_data->reploff != redirect_state.end - 1 ||
                primary->repl_data->read_reploff != redirect_state.end - 1) {
                redirectFallbackOrRetry();
                return;
            }
            redirectReset();
            server.repl_state = REPL_STATE_CONNECT;
        }
    }
}

int replRedirectStart(connection *primary_conn, const char *reply) {
    char replid[CONFIG_RUN_ID_SIZE + 1], peer[256];
    long long start, end;
    char extra;
    char control[512];
    size_t reply_len = strlen(reply);
    if (reply_len >= sizeof(control)) return C_ERR;
    memcpy(control, reply, reply_len + 1);
    if (reply_len >= 2 && control[reply_len - 2] == '\r' && control[reply_len - 1] == '\n')
        control[reply_len - 2] = '\0';
    if (server.cluster_enabled || !server.cached_primary ||
        sscanf(control, "+REDIRECT %40s %255s %lld %lld %c", replid, peer, &start, &end, &extra) != 4 ||
        strlen(replid) != CONFIG_RUN_ID_SIZE || strlen(peer) >= sizeof(redirect_state.peer) ||
        strcasecmp(replid, server.cached_primary->repl_data->replid) ||
        start != server.cached_primary->repl_data->reploff + 1 || end <= start)
        return C_ERR;

    redirectReset();
    valkey_strlcpy(redirect_state.replid, replid, sizeof(redirect_state.replid));
    valkey_strlcpy(redirect_state.peer, peer, sizeof(redirect_state.peer));
    redirect_state.end = end;
    redirect_state.payload_left = 0;
    redirect_state.last_io = server.unixtime;
    server.repl_state = REPL_STATE_CATCHUP_REDIRECT;
    if (primary_conn) {
        connSetReadHandler(primary_conn, NULL);
        connClose(primary_conn);
        if (server.repl_transfer_s == primary_conn) server.repl_transfer_s = NULL;
    }
    server.cached_primary->conn = NULL;
    if (redirectConnectPeer() == C_ERR) {
        redirect_state.retries = 1;
        if (redirectConnectPeer() == C_ERR) {
            redirectFallbackOrRetry();
            return C_OK; /* Parent connection is closed; fallback is already scheduled. */
        }
    }
    return C_OK;
}

int replRedirectIsActive(void) {
    return redirect_state.conn != NULL;
}

void replRedirectCron(void) {
    if (redirect_state.conn && server.repl_state == REPL_STATE_CATCHUP_REDIRECT &&
        server.unixtime - redirect_state.last_io > server.repl_timeout)
        redirectFallbackOrRetry();
}

void replRedirectAbort(void) {
    redirectReset();
}
