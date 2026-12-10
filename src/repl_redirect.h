/* Bounded peer range catch-up. */
#ifndef VALKEY_REPL_REDIRECT_H
#define VALKEY_REPL_REDIRECT_H

#include "server.h"

int replRedirectRecordAdvertisement(client *replica, const char *advertisement);
sds replRedirectGetAdvertisement(void);
int replRedirectPeerAvailable(const char *replid, long long start, char *peer, size_t peer_len, long long *end);
int replRedirectEmitReply(client *c, const char *replid, const char *peer, long long start, long long end);
int replRedirectServeRequest(client *c, const char *request);
int replRedirectStart(connection *primary_conn, const char *reply);
int replRedirectIsActive(void);
void replRedirectAbort(void);

#endif
