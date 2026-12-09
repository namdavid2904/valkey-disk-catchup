#include "server.h"
#include "repl_suffix.h"

/* Scaffold only: the on-disk format and spill path land in later commits.
 * With repl-suffix-max-bytes at its default of 0 the feature stays off, and
 * every query below reports empty / unavailable so PSYNC matches stock. */

void replSuffixInit(void) {
    /* No files opened until max-bytes is non-zero and a spill occurs. */
}

void replSuffixShutdown(void) {
    /* Nothing to flush yet. */
}

void replSuffixDrop(void) {
    /* Nothing to discard yet. */
}

int replSuffixContains(const char *replid, long long offset) {
    UNUSED(replid);
    UNUSED(offset);
    return 0;
}

long long replSuffixRead(const char *replid, long long offset, char *buf, long long len) {
    UNUSED(replid);
    UNUSED(offset);
    UNUSED(buf);
    UNUSED(len);
    return -1;
}

int replSuffixAppend(const char *replid, long long offset, const char *data, size_t len) {
    UNUSED(replid);
    UNUSED(offset);
    UNUSED(data);
    UNUSED(len);
    return C_ERR;
}

long long replSuffixEvictOldest(long long need_bytes) {
    UNUSED(need_bytes);
    return -1;
}

void replSuffixPinMin(long long offset) {
    UNUSED(offset);
}

void replSuffixUnpin(long long offset) {
    UNUSED(offset);
}

long long replSuffixBaseOffset(void) {
    return -1;
}

long long replSuffixLength(void) {
    return 0;
}

int replSuffixIsBroken(void) {
    return 0;
}
