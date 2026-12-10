#ifndef REPL_SUFFIX_H
#define REPL_SUFFIX_H

#include <stddef.h>

/* Replication suffix file (disk catch-up).
 *
 * When holds exist and the in-memory backlog is about to forget bytes those
 * holds still need, the primary copies those stream bytes into a capped file
 * on disk. PSYNC can then answer DISK from this file instead of a full sync.
 *
 * This header is the stable surface for later shared-read (fanout) and sibling
 * redirect work. Callers must not invent their own spill format or trim rules.
 *
 * Semantics (invariants):
 * - Empty holds => nothing is spilled.
 * - Payload bytes are exact replication stream bytes (same as replBufBlock).
 * - A torn or corrupt file is deleted on open; missing range means FULL.
 * - Files are kept across restart only after a clean shutdown; unclean → unlink.
 * - Cap eviction deletes the oldest contiguous prefix only; never punch holes.
 * - repl-suffix-max-bytes 0 disables the feature (no spill, contains is false).
 *
 * Return conventions for read:
 * - >0  number of bytes copied into buf
 * -  0  suffix EOF at this offset only (not "safe to attach to backlog";
 *       Serve owns continuity vs the in-memory backlog)
 * - -1  missing, broken, or disabled
 */

void replSuffixInit(void);
void replSuffixShutdown(void);

/* After loadDataFromDisk restores replid/replid2: reopen those files, unlink
 * orphans, and free in-memory slots outside the current history set. */
void replSuffixAfterLoad(void);

/* Discard all suffix state and on-disk files for the current history. */
void replSuffixDrop(void);

/* Copy trimmed backlog bytes into the spill queue for BIO append.
 * Fast-path: max-bytes 0 → C_ERR with no work. Queue full → C_ERR (skip).
 * Apply BIO completions on the main thread via replSuffixSpillPoll(). */
int replSuffixSpill(const char *replid, long long offset, const char *data, size_t len);
void replSuffixSpillPoll(void);
size_t replSuffixSpillPending(void);

/* Unit-test helpers: sync Append, or queue without BIO then complete later. */
void replSuffixSpillSetSyncForTest(int on);
void replSuffixSpillSetDeferBioForTest(int on);
void replSuffixSpillCompleteDeferredForTest(void);

/* BIO worker entry: write one spill chunk's payload (see bio.c). */
void replSuffixBioWrite(void *chunk);

/* True if that replid's file covers offset (strict; no cross-id fallback). */
int replSuffixContains(const char *replid, long long offset);

/* Copy up to len bytes starting at offset into buf. See return conventions.
 * When replid is in the current history set but its file misses the offset,
 * falls back to the other history file (post-failover spill lives under
 * server.replid only — avoids double-counting the cap). */
long long replSuffixRead(const char *replid, long long offset, char *buf, long long len);

/* True when Read would return 0 at offset only because BIO spill has not
 * committed yet (committed end == offset and pending_len > 0). Same history
 * fallback as Read. Serve must wait instead of treating this as a gap. */
int replSuffixAwaitingSpill(const char *replid, long long offset);

/* Append contiguous stream bytes that begin at offset. C_OK / C_ERR. */
int replSuffixAppend(const char *replid, long long offset, const char *data, size_t len);

/* Evict oldest prefix until at least need_bytes are free, or as far as pins
 * allow. Returns the new base offset, or -1 if the base did not move. The
 * caller must run replHoldsSuffixBaseMoved() when the base advances. */
long long replSuffixEvictOldest(long long need_bytes);

/* Pin the lowest offset an in-flight reader still needs; unpin when done.
 * Cap eviction must not move the base past any active pin. Advance moves an
 * existing pin forward without a Cap window where the floor is briefly gone;
 * Cap itself runs on Append / ApplyMaxBytes / Unpin — not on every advance. */
void replSuffixPinMin(long long offset);
void replSuffixUnpin(long long offset);
void replSuffixPinAdvance(long long old_off, long long new_off);
/* Lowest active Serve pin, or -1 if none. Spill uses this with hold mins. */
long long replSuffixPinMinOffset(void);

long long replSuffixBaseOffset(void); /* -1 if none */
long long replSuffixLength(void);     /* payload bytes; 0 if none */
int replSuffixIsBroken(void);         /* non-zero after unrecoverable I/O */

/* CONFIG SET repl-suffix-max-bytes apply: enable/open, shrink+notify holds. */
void replSuffixApplyMaxBytes(void);

#endif
