/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "server.h"
#include "endianconv.h"
#include "repl_suffix.h"

#include "bio.h"

#include <dirent.h>
#include <fcntl.h>
#include <limits.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <sys/stat.h>
#include <unistd.h>

/* On-disk layout (little-endian fixed fields, no full-payload CRC):
 *
 *   [header 76 bytes]
 *   [payload: payload_len raw replication-stream bytes]
 *
 * Version 2 dropped the trailing sparse index from v1. Seek is
 * HDR + (logical - base). Open requires size == HDR + payload_len;
 * any index-era or size mismatch → unlink (torn → FULL).
 *
 * Append commits by writing payload first, then updating header
 * payload_len. A crash before the header update leaves size vs
 * payload_len inconsistent → unlink on open.
 *
 * Clean shutdown: fsync open files, then write a dir-level "clean"
 * marker. Init keeps files only when that marker is present; otherwise
 * unlink every suffix-*.dat (holds do not survive restart).
 */

#define REPL_SUFFIX_MAGIC 0x58534652u /* 'RSFX' */
#define REPL_SUFFIX_VERSION 2u
#define REPL_SUFFIX_MAX_FILES 2
#define REPL_SUFFIX_HDR_SIZE 76
#define REPL_SUFFIX_CLEAN_NAME "clean"

typedef struct {
    int fd;
    char path[PATH_MAX];
    char replid[CONFIG_RUN_ID_SIZE + 1];
    long long base_offset;
    long long payload_len; /* committed visible length */
    long long pending_len; /* in-flight BIO spill bytes not yet committed */
    int open;
} replSuffixFile;

/* In-flight spill chunk: BIO writes payload; main commits length. */
typedef struct replSuffixSpillChunk {
    char path[PATH_MAX];
    char replid[CONFIG_RUN_ID_SIZE + 1];
    long long offset;
    long long file_off;
    size_t len;
    char *data;
    _Atomic uint64_t epoch; /* 0 = invalidated (gap / drop); BIO must not write */
    _Atomic int done;
    int status; /* C_OK / C_ERR after BIO */
    struct replSuffixSpillChunk *next;
} replSuffixSpillChunk;

static struct {
    int ready;
    int broken;
    char dir[PATH_MAX];
    replSuffixFile files[REPL_SUFFIX_MAX_FILES];
    long long *pins;
    size_t pin_count;
    size_t pin_cap;
    size_t spill_pending_bytes;
    uint64_t spill_epoch;
    replSuffixSpillChunk *spill_inflight; /* main-thread list */
    int spill_sync;                       /* unit tests: Append on caller thread */
    int spill_defer_bio;                  /* unit tests: skip BIO submit */
} suffix;

#define REPL_SUFFIX_SPILL_QUEUE_MAX (16 * 1024 * 1024)

static void replSuffixSpillCancelAll(void);
static void replSuffixSpillChunkFree(replSuffixSpillChunk *chunk);
static void replSuffixEnforceCap(void);
static void replSuffixEnforceCapBatched(void);

/* -------------------- helpers -------------------- */

/* server.logfile is unset in some unit-test processes; skip logging then. */
static void replSuffixLog(int level, const char *fmt, ...) {
    va_list ap;
    char msg[LOG_MAX_LEN];

    if (!server.logfile) return;
    va_start(ap, fmt);
    vsnprintf(msg, sizeof(msg), fmt, ap);
    va_end(ap);
    serverLogRaw(level, msg);
}

static void replSuffixMarkBroken(void) {
    if (!suffix.broken) {
        replSuffixLog(LL_WARNING, "Replication suffix marked broken; disk catch-up "
                                  "disabled until restart");
    }
    suffix.broken = 1;
}

static int replSuffixDisabled(void) {
    return server.repl_suffix_max_bytes == 0 || suffix.broken;
}

static long long replSuffixPayloadFileOff(long long payload_off) {
    return (long long)REPL_SUFFIX_HDR_SIZE + payload_off;
}

static long long replSuffixExpectedSize(long long payload_len) {
    return replSuffixPayloadFileOff(payload_len);
}

static void replSuffixEncodeHeader(unsigned char *buf,
                                   const char *replid,
                                   long long base_offset,
                                   long long payload_len) {
    uint32_t magic = REPL_SUFFIX_MAGIC;
    uint32_t version = REPL_SUFFIX_VERSION;
    uint32_t zero = 0;
    int64_t base = base_offset;
    int64_t plen = payload_len;

    memset(buf, 0, REPL_SUFFIX_HDR_SIZE);
    magic = intrev32ifbe(magic);
    version = intrev32ifbe(version);
    base = intrev64ifbe(base);
    plen = intrev64ifbe(plen);

    memcpy(buf + 0, &magic, 4);
    memcpy(buf + 4, &version, 4);
    memcpy(buf + 8, replid, CONFIG_RUN_ID_SIZE);
    /* bytes 48..51 pad already zero */
    memcpy(buf + 52, &base, 8);
    memcpy(buf + 60, &plen, 8);
    /* bytes 68..75 reserved (were index_count / reserved in v1) */
    memcpy(buf + 68, &zero, 4);
    memcpy(buf + 72, &zero, 4);
}

static int replSuffixDecodeHeader(const unsigned char *buf,
                                  char *replid,
                                  long long *base_offset,
                                  long long *payload_len) {
    uint32_t magic, version;
    int64_t base, plen;

    memcpy(&magic, buf + 0, 4);
    memcpy(&version, buf + 4, 4);
    memcpy(replid, buf + 8, CONFIG_RUN_ID_SIZE);
    replid[CONFIG_RUN_ID_SIZE] = '\0';
    memcpy(&base, buf + 52, 8);
    memcpy(&plen, buf + 60, 8);

    magic = intrev32ifbe(magic);
    version = intrev32ifbe(version);
    base = intrev64ifbe(base);
    plen = intrev64ifbe(plen);

    /* v1 index-bearing files and other versions are unlinked on open. */
    if (magic != REPL_SUFFIX_MAGIC || version != REPL_SUFFIX_VERSION) return 0;
    if (plen < 0 || base < 0) return 0;
    *base_offset = base;
    *payload_len = plen;
    return 1;
}

/* "/suffix-" + 40-char replid + ".dat" + NUL */
#define REPL_SUFFIX_NAME_LEN (8 + CONFIG_RUN_ID_SIZE + 4 + 1)

static int replSuffixResolveDir(char *buf, size_t buflen) {
    /* Leave room so replSuffixPathFor can append the filename. */
    if (buflen <= REPL_SUFFIX_NAME_LEN) return 0;
    size_t lim = buflen - REPL_SUFFIX_NAME_LEN;

    if (server.repl_suffix_dir && server.repl_suffix_dir[0]) {
        size_t n = strlen(server.repl_suffix_dir);
        if (n == 0 || n >= lim) return 0;
        memcpy(buf, server.repl_suffix_dir, n + 1);
        return 1;
    }
    /* Default: <cwd>/repl-suffix. CONFIG dir chdirs here before Init. */
    char cwd[PATH_MAX];
    if (getcwd(cwd, sizeof(cwd)) == NULL) return 0;
    size_t cwdlen = strlen(cwd);
    if (cwdlen + 12 >= lim) return 0;
    memcpy(buf, cwd, cwdlen);
    memcpy(buf + cwdlen, "/repl-suffix", 13);
    return 1;
}

/* Build "<dir>/suffix-<replid>.dat". Returns 0 if it would not fit. */
static int replSuffixPathFor(const char *dir, const char *replid, char *out, size_t outlen) {
    size_t dirlen = strlen(dir);
    if (dirlen + REPL_SUFFIX_NAME_LEN > outlen) return 0;
    memcpy(out, dir, dirlen);
    memcpy(out + dirlen, "/suffix-", 8);
    memcpy(out + dirlen + 8, replid, CONFIG_RUN_ID_SIZE);
    memcpy(out + dirlen + 8 + CONFIG_RUN_ID_SIZE, ".dat", 5); /* includes NUL */
    return 1;
}

static int replSuffixCleanPath(char *out, size_t outlen) {
    size_t dirlen = strlen(suffix.dir);
    size_t namelen = strlen(REPL_SUFFIX_CLEAN_NAME);
    if (dirlen + 1 + namelen + 1 > outlen) return 0;
    memcpy(out, suffix.dir, dirlen);
    out[dirlen] = '/';
    memcpy(out + dirlen + 1, REPL_SUFFIX_CLEAN_NAME, namelen + 1);
    return 1;
}

static int replSuffixHasCleanMarker(void) {
    char path[PATH_MAX];
    if (!replSuffixCleanPath(path, sizeof(path))) return 0;
    return access(path, F_OK) == 0;
}

static void replSuffixWriteCleanMarker(void) {
    char path[PATH_MAX];
    int fd;

    if (!suffix.dir[0]) return;
    if (!replSuffixCleanPath(path, sizeof(path))) return;
    fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return;
    (void)fsync(fd);
    close(fd);
}

static void replSuffixRemoveCleanMarker(void) {
    char path[PATH_MAX];
    if (!replSuffixCleanPath(path, sizeof(path))) return;
    unlink(path);
}

/* Dirent name is "suffix-" + 40-char replid + ".dat" (no leading slash). */
static int replSuffixIsDataFileName(const char *name) {
    size_t n = strlen(name);
    if (n != 7 + CONFIG_RUN_ID_SIZE + 4) return 0;
    if (memcmp(name, "suffix-", 7) != 0) return 0;
    if (memcmp(name + 7 + CONFIG_RUN_ID_SIZE, ".dat", 4) != 0) return 0;
    return 1;
}

static int replSuffixIdIsCurrent(const char *replid) {
    if (!replid) return 0;
    if (memcmp(replid, server.replid, CONFIG_RUN_ID_SIZE) == 0) return 1;
    if (server.second_replid_offset >= 0 &&
        memcmp(server.replid2, server.replid, CONFIG_RUN_ID_SIZE) != 0 &&
        memcmp(replid, server.replid2, CONFIG_RUN_ID_SIZE) == 0)
        return 1;
    return 0;
}

static void replSuffixUnlinkDataFiles(int only_orphans) {
    DIR *d;
    struct dirent *de;
    char path[PATH_MAX];
    size_t dirlen;

    if (!suffix.dir[0]) return;
    d = opendir(suffix.dir);
    if (!d) return;
    dirlen = strlen(suffix.dir);
    while ((de = readdir(d)) != NULL) {
        char replid[CONFIG_RUN_ID_SIZE + 1];
        if (!replSuffixIsDataFileName(de->d_name)) continue;
        if (only_orphans) {
            memcpy(replid, de->d_name + 7, CONFIG_RUN_ID_SIZE);
            replid[CONFIG_RUN_ID_SIZE] = '\0';
            if (replSuffixIdIsCurrent(replid)) continue;
        }
        if (dirlen + 1 + strlen(de->d_name) + 1 > sizeof(path)) continue;
        memcpy(path, suffix.dir, dirlen);
        path[dirlen] = '/';
        memcpy(path + dirlen + 1, de->d_name, strlen(de->d_name) + 1);
        unlink(path);
    }
    closedir(d);
}

static void replSuffixUnlinkAllDataFiles(void) {
    replSuffixUnlinkDataFiles(0);
}

static void replSuffixUnlinkOrphanDataFiles(void) {
    replSuffixUnlinkDataFiles(1);
}

static void replSuffixFileReset(replSuffixFile *f) {
    if (f->fd >= 0) {
        close(f->fd);
        f->fd = -1;
    }
    memset(f, 0, sizeof(*f));
    f->fd = -1;
    f->base_offset = -1;
}

static int replSuffixWriteHeader(replSuffixFile *f) {
    unsigned char buf[REPL_SUFFIX_HDR_SIZE];
    replSuffixEncodeHeader(buf, f->replid, f->base_offset, f->payload_len);
    if (pwrite(f->fd, buf, REPL_SUFFIX_HDR_SIZE, 0) != REPL_SUFFIX_HDR_SIZE) return 0;
    return 1;
}

static void replSuffixUnlinkPath(const char *path) {
    if (path && path[0]) unlink(path);
}

static int replSuffixReadFully(int fd, void *buf, size_t n, off_t off) {
    size_t got = 0;
    while (got < n) {
        ssize_t r = pread(fd, (char *)buf + got, n - got, off + (off_t)got);
        if (r <= 0) return 0;
        got += (size_t)r;
    }
    return 1;
}

static int replSuffixOpenExisting(replSuffixFile *f) {
    unsigned char hdr[REPL_SUFFIX_HDR_SIZE];
    char replid[CONFIG_RUN_ID_SIZE + 1];
    long long base, plen;
    struct stat st;

    f->fd = open(f->path, O_RDWR);
    if (f->fd < 0) return 0;
    if (fstat(f->fd, &st) != 0) goto bad;
    if (st.st_size < REPL_SUFFIX_HDR_SIZE) goto bad;
    if (!replSuffixReadFully(f->fd, hdr, REPL_SUFFIX_HDR_SIZE, 0)) goto bad;
    if (!replSuffixDecodeHeader(hdr, replid, &base, &plen)) goto bad;
    if (memcmp(replid, f->replid, CONFIG_RUN_ID_SIZE) != 0) goto bad;
    /* Index-era files are larger than HDR + payload_len → unlink. */
    if (st.st_size != replSuffixExpectedSize(plen)) goto bad;

    f->base_offset = base;
    f->payload_len = plen;
    f->open = 1;
    return 1;

bad:
    close(f->fd);
    f->fd = -1;
    replSuffixUnlinkPath(f->path);
    f->base_offset = -1;
    f->payload_len = 0;
    f->open = 0;
    return 0;
}

static int replSuffixCreateNew(replSuffixFile *f, long long base_offset) {
    f->fd = open(f->path, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (f->fd < 0) return 0;
    f->base_offset = base_offset;
    f->payload_len = 0;
    if (!replSuffixWriteHeader(f)) {
        close(f->fd);
        f->fd = -1;
        replSuffixUnlinkPath(f->path);
        return 0;
    }
    f->open = 1;
    return 1;
}

static replSuffixFile *replSuffixFind(const char *replid) {
    if (!replid) return NULL;
    for (int i = 0; i < REPL_SUFFIX_MAX_FILES; i++) {
        if (suffix.files[i].open && memcmp(suffix.files[i].replid, replid, CONFIG_RUN_ID_SIZE) == 0)
            return &suffix.files[i];
    }
    return NULL;
}

static replSuffixFile *replSuffixSlot(void) {
    for (int i = 0; i < REPL_SUFFIX_MAX_FILES; i++) {
        if (!suffix.files[i].open) return &suffix.files[i];
    }
    return NULL;
}

/* Free a slot whose replid is outside {replid, replid2}. Max two files. */
static replSuffixFile *replSuffixReclaimSlot(void) {
    for (int i = 0; i < REPL_SUFFIX_MAX_FILES; i++) {
        if (!suffix.files[i].open) continue;
        if (replSuffixIdIsCurrent(suffix.files[i].replid)) continue;
        replSuffixUnlinkPath(suffix.files[i].path);
        replSuffixFileReset(&suffix.files[i]);
        return &suffix.files[i];
    }
    return NULL;
}

static replSuffixFile *replSuffixPrimary(void) {
    return replSuffixFind(server.replid);
}

static int replSuffixEnsureDir(void) {
    if (!suffix.dir[0]) {
        if (!replSuffixResolveDir(suffix.dir, sizeof(suffix.dir))) return 0;
    }
    if (dirCreateIfMissing(suffix.dir) == -1) return 0;
    return 1;
}

static void replSuffixTryOpenId(replSuffixFile *f, const char *replid) {
    memset(f, 0, sizeof(*f));
    f->fd = -1;
    f->base_offset = -1;
    memcpy(f->replid, replid, CONFIG_RUN_ID_SIZE);
    f->replid[CONFIG_RUN_ID_SIZE] = '\0';
    if (!replSuffixPathFor(suffix.dir, replid, f->path, sizeof(f->path))) return;
    if (access(f->path, F_OK) != 0) return;
    (void)replSuffixOpenExisting(f);
}

static void replSuffixOpenCurrentHistory(void) {
    int slot = 0;

    if (!suffix.dir[0]) return;

    if (server.replid[0]) {
        replSuffixTryOpenId(&suffix.files[slot], server.replid);
        if (suffix.files[slot].open) slot++;
    }
    if (slot < REPL_SUFFIX_MAX_FILES && server.replid2[0] && server.second_replid_offset >= 0 &&
        memcmp(server.replid2, server.replid, CONFIG_RUN_ID_SIZE) != 0) {
        replSuffixTryOpenId(&suffix.files[slot], server.replid2);
    }
}

static replSuffixFile *replSuffixGetOrCreate(const char *replid, long long base_offset, int create) {
    replSuffixFile *f = replSuffixFind(replid);
    if (f) return f;
    if (!create) return NULL;
    if (!replSuffixEnsureDir()) return NULL;

    f = replSuffixSlot();
    if (!f) f = replSuffixReclaimSlot();
    if (!f) return NULL;

    memset(f, 0, sizeof(*f));
    f->fd = -1;
    f->base_offset = -1;
    memcpy(f->replid, replid, CONFIG_RUN_ID_SIZE);
    f->replid[CONFIG_RUN_ID_SIZE] = '\0';
    if (!replSuffixPathFor(suffix.dir, replid, f->path, sizeof(f->path))) return NULL;

    if (access(f->path, F_OK) == 0) {
        if (replSuffixOpenExisting(f)) return f;
        /* Torn/corrupt was unlinked; fall through to create. */
    }
    if (!replSuffixCreateNew(f, base_offset)) return NULL;
    return f;
}

static long long replSuffixPinFloor(void) {
    if (suffix.pin_count == 0) return LLONG_MAX;
    long long floor = suffix.pins[0];
    for (size_t i = 1; i < suffix.pin_count; i++) {
        if (suffix.pins[i] < floor) floor = suffix.pins[i];
    }
    return floor;
}

static int replSuffixSeekPayload(replSuffixFile *f, long long offset, long long *file_off) {
    if (!f->open || f->payload_len <= 0) return 0;
    if (offset < f->base_offset || offset >= f->base_offset + f->payload_len) return 0;
    *file_off = replSuffixPayloadFileOff(offset - f->base_offset);
    return 1;
}

static int replSuffixRewriteFrom(replSuffixFile *f, long long new_base) {
    long long old_base = f->base_offset;
    long long old_len = f->payload_len;
    long long drop = new_base - old_base;
    long long keep = old_len - drop;
    char tmppath[PATH_MAX];
    unsigned char *buf = NULL;
    int tfd = -1;
    replSuffixFile nf;

    if (drop <= 0) return 1;
    if (keep < 0) return 0;

    size_t pathlen = strlen(f->path);
    if (pathlen + 4 >= sizeof(tmppath)) return 0; /* ".tmp" */
    memcpy(tmppath, f->path, pathlen);
    memcpy(tmppath + pathlen, ".tmp", 5);
    memset(&nf, 0, sizeof(nf));
    nf.fd = -1;
    memcpy(nf.replid, f->replid, sizeof(nf.replid));
    nf.base_offset = new_base;
    nf.payload_len = keep;
    memcpy(nf.path, f->path, sizeof(nf.path));

    tfd = open(tmppath, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (tfd < 0) return 0;
    nf.fd = tfd;

    if (keep > 0) {
        buf = zmalloc(keep > 1024 * 1024 ? 1024 * 1024 : (size_t)keep);
        if (!buf) goto err;
        long long left = keep;
        long long src = replSuffixPayloadFileOff(drop);
        long long dst = REPL_SUFFIX_HDR_SIZE;
        while (left > 0) {
            size_t chunk = left > 1024 * 1024 ? 1024 * 1024 : (size_t)left;
            if (!replSuffixReadFully(f->fd, buf, chunk, src)) goto err;
            if (pwrite(tfd, buf, chunk, dst) != (ssize_t)chunk) goto err;
            src += chunk;
            dst += chunk;
            left -= chunk;
        }
    }

    if (!replSuffixWriteHeader(&nf)) goto err;
    if (ftruncate(tfd, replSuffixExpectedSize(keep)) != 0) goto err;

    /* Swap onto the live path. rename replaces the directory entry so any BIO
     * fd opened on the old inode keeps writing an orphan; the live path is the
     * new file. Caller must have invalidated that replid's in-flight chunks. */
    close(f->fd);
    f->fd = -1;
    if (rename(tmppath, f->path) != 0) goto err;
    f->base_offset = nf.base_offset;
    f->payload_len = nf.payload_len;
    f->fd = tfd;
    f->open = 1;
    zfree(buf);
    return 1;

err:
    if (tfd >= 0) close(tfd);
    unlink(tmppath);
    zfree(buf);
    replSuffixMarkBroken();
    return 0;
}

/* -------------------- public API -------------------- */

void replSuffixInit(void) {
    memset(&suffix, 0, sizeof(suffix));
    for (int i = 0; i < REPL_SUFFIX_MAX_FILES; i++) {
        suffix.files[i].fd = -1;
        suffix.files[i].base_offset = -1;
    }
    suffix.ready = 1;
    suffix.spill_epoch = 1; /* 0 reserved: chunk invalidated (gap / drop) */

    /* Disabled: no mkdir / no open / no unclean GC (stock path). */
    if (server.repl_suffix_max_bytes == 0) return;

    if (!replSuffixResolveDir(suffix.dir, sizeof(suffix.dir))) return;

    /* Keep files only after a prior clean shutdown; otherwise wipe. */
    if (replSuffixHasCleanMarker()) {
        replSuffixRemoveCleanMarker();
    } else {
        replSuffixUnlinkAllDataFiles();
    }

    /* Open existing files for current history if present; torn → unlink.
     * loadDataFromDisk may still change replid2; replSuffixAfterLoad refreshes. */
    replSuffixOpenCurrentHistory();
}

void replSuffixAfterLoad(void) {
    int i;

    if (!suffix.ready || server.repl_suffix_max_bytes == 0) return;
    if (!suffix.dir[0] && !replSuffixResolveDir(suffix.dir, sizeof(suffix.dir))) return;

    for (i = 0; i < REPL_SUFFIX_MAX_FILES; i++) replSuffixFileReset(&suffix.files[i]);
    replSuffixUnlinkOrphanDataFiles();
    replSuffixOpenCurrentHistory();
}

void replSuffixShutdown(void) {
    if (!suffix.ready) return;
    /* Finish or abandon in-flight spill before closing fds. */
    if (!suffix.spill_sync) bioDrainWorker(BIO_REPL_SUFFIX);
    replSuffixSpillPoll();
    replSuffixSpillCancelAll();
    replSuffixSpillPoll();
    for (int i = 0; i < REPL_SUFFIX_MAX_FILES; i++) {
        if (suffix.files[i].fd >= 0) {
            /* Best-effort durability on clean shutdown only. */
            fsync(suffix.files[i].fd);
        }
        replSuffixFileReset(&suffix.files[i]);
    }
    /* Marker means the next Init may reopen leftover files. */
    if (suffix.dir[0]) replSuffixWriteCleanMarker();
    zfree(suffix.pins);
    memset(&suffix, 0, sizeof(suffix));
    for (int i = 0; i < REPL_SUFFIX_MAX_FILES; i++) {
        suffix.files[i].fd = -1;
        suffix.files[i].base_offset = -1;
    }
}

void replSuffixDrop(void) {
    int had_files = 0;

    if (!suffix.ready) return;
    /* Abort in-flight Serve before wiping pins / files. */
    replSuffixServeAbortAll();
    replSuffixSpillCancelAll();
    for (int i = 0; i < REPL_SUFFIX_MAX_FILES; i++) {
        if (suffix.files[i].path[0]) {
            had_files = 1;
            replSuffixUnlinkPath(suffix.files[i].path);
        }
        replSuffixFileReset(&suffix.files[i]);
    }
    if (had_files) replSuffixLog(LL_NOTICE, "Replication suffix files dropped");
    zfree(suffix.pins);
    suffix.pins = NULL;
    suffix.pin_count = 0;
    suffix.pin_cap = 0;
    suffix.broken = 0;
    /* Keep dir / ready so later appends can recreate. */
}

int replSuffixContains(const char *replid, long long offset) {
    if (!suffix.ready || replSuffixDisabled() || !replid) return 0;
    replSuffixFile *f = replSuffixFind(replid);
    if (!f || !f->open || f->payload_len <= 0) return 0;
    return offset >= f->base_offset && offset < f->base_offset + f->payload_len;
}

/* Strict read from one open file. Same return conventions as replSuffixRead. */
static long long replSuffixReadFile(replSuffixFile *f, long long offset, char *buf, long long len) {
    long long available, toread, file_off;

    if (!f || !f->open) return -1;
    if (offset < f->base_offset) return -1;
    if (offset >= f->base_offset + f->payload_len) return 0;

    available = (f->base_offset + f->payload_len) - offset;
    toread = len < available ? len : available;
    if (!replSuffixSeekPayload(f, offset, &file_off)) return -1;
    if (!replSuffixReadFully(f->fd, buf, (size_t)toread, file_off)) {
        replSuffixMarkBroken();
        return -1;
    }
    return toread;
}

/* Previous-id bytes are only valid through second_replid_offset (PSYNC history). */
static int replSuffixReplid2OffsetAllowed(long long offset) {
    return server.second_replid_offset >= 0 && offset <= server.second_replid_offset;
}

static int replSuffixIsReplid2(const char *replid) {
    return server.second_replid_offset >= 0 &&
           memcmp(server.replid2, server.replid, CONFIG_RUN_ID_SIZE) != 0 &&
           memcmp(replid, server.replid2, CONFIG_RUN_ID_SIZE) == 0;
}

long long replSuffixRead(const char *replid, long long offset, char *buf, long long len) {
    long long n;

    if (!suffix.ready || replSuffixDisabled() || !replid || !buf || len <= 0) return -1;

    /* Prefer the caller's id when it covers the offset and history allows it. */
    if (replSuffixContains(replid, offset)) {
        if (replSuffixIsReplid2(replid) && !replSuffixReplid2OffsetAllowed(offset)) return -1;
        return replSuffixReadFile(replSuffixFind(replid), offset, buf, len);
    }

    /* After failover, trim spills under server.replid only (one copy; cap-safe).
     * HasRange already searches both history files by offset. Read must too when
     * the claimed id is still in the current history set — otherwise DISK decide
     * succeeds and Serve/Read(replid2) misses bytes that live under replid. */
    if (!replSuffixIdIsCurrent(replid)) return -1;

    if (memcmp(replid, server.replid, CONFIG_RUN_ID_SIZE) != 0 &&
        replSuffixContains(server.replid, offset)) {
        return replSuffixReadFile(replSuffixFind(server.replid), offset, buf, len);
    }
    if (replSuffixIsReplid2(server.replid2) && memcmp(replid, server.replid2, CONFIG_RUN_ID_SIZE) != 0 &&
        replSuffixReplid2OffsetAllowed(offset) && replSuffixContains(server.replid2, offset)) {
        return replSuffixReadFile(replSuffixFind(server.replid2), offset, buf, len);
    }

    /* Claimed file may exist but not cover offset: preserve EOF vs missing. */
    n = replSuffixReadFile(replSuffixFind(replid), offset, buf, len);
    return n;
}

static int replSuffixFileEndsAt(replSuffixFile *f, long long offset) {
    return f && f->open && offset == f->base_offset + f->payload_len;
}

/* True when any history-eligible file ends at offset with BIO still pending.
 * Do not stop at the first EOF match: after failover the claimed id's file may
 * end here with pending_len 0 while server.replid still has an in-flight write. */
int replSuffixAwaitingSpill(const char *replid, long long offset) {
    replSuffixFile *f;

    if (!suffix.ready || replSuffixDisabled() || !replid) return 0;
    if (!replSuffixIdIsCurrent(replid)) return 0;

    f = replSuffixFind(replid);
    if (replSuffixFileEndsAt(f, offset) &&
        !(replSuffixIsReplid2(replid) && !replSuffixReplid2OffsetAllowed(offset)) && f->pending_len > 0)
        return 1;

    if (memcmp(replid, server.replid, CONFIG_RUN_ID_SIZE) != 0) {
        f = replSuffixFind(server.replid);
        if (replSuffixFileEndsAt(f, offset) && f->pending_len > 0) return 1;
    }
    if (replSuffixIsReplid2(server.replid2) && memcmp(replid, server.replid2, CONFIG_RUN_ID_SIZE) != 0 &&
        replSuffixReplid2OffsetAllowed(offset)) {
        f = replSuffixFind(server.replid2);
        if (replSuffixFileEndsAt(f, offset) && f->pending_len > 0) return 1;
    }
    return 0;
}

/* Drop reservations for in-flight BIO chunks of one replid. Gap / empty-current
 * is a policy reset, not I/O failure — do not MarkBroken when those jobs finish. */
static void replSuffixInvalidateInflightForReplid(const char *replid) {
    replSuffixSpillChunk *chunk = suffix.spill_inflight;
    while (chunk) {
        uint64_t ep = atomic_load_explicit(&chunk->epoch, memory_order_relaxed);
        if (ep != 0 && memcmp(chunk->replid, replid, CONFIG_RUN_ID_SIZE) == 0) {
            if (suffix.spill_pending_bytes >= chunk->len) suffix.spill_pending_bytes -= chunk->len;
            /* Release so BIO sees 0 before we truncate / reuse the file. */
            atomic_store_explicit(&chunk->epoch, 0, memory_order_release);
        }
        chunk = chunk->next;
    }
}

/* Empty the current file and adopt offset as the new base (gap / restart). */
static int replSuffixEmptyCurrent(replSuffixFile *f, long long offset) {
    char replid[CONFIG_RUN_ID_SIZE + 1];
    char path[PATH_MAX];

    /* Invalidate first so Poll will not commit. Then unlink+recreate so any
     * BIO that already passed its epoch check and is in pwrite cannot mutate
     * the live inode Serve will read (stale fd keeps the orphaned inode). */
    replSuffixInvalidateInflightForReplid(f->replid);
    f->payload_len = 0;
    f->pending_len = 0;
    memcpy(replid, f->replid, sizeof(replid));
    memcpy(path, f->path, sizeof(path));

    if (f->fd >= 0) {
        close(f->fd);
        f->fd = -1;
    }
    f->open = 0;
    replSuffixUnlinkPath(path);
    memcpy(f->replid, replid, sizeof(f->replid));
    memcpy(f->path, path, sizeof(f->path));
    if (!replSuffixCreateNew(f, offset)) {
        replSuffixMarkBroken();
        return 0;
    }
    /* Same as eviction: holds below the new base can only FULL now. */
    replHoldsSuffixBaseMoved(offset);
    return 1;
}

/* Make f ready to accept a contiguous append at offset. Handles empty-base
 * adopt and gap→empty-current. Returns 0 on failure (broken). */
static int replSuffixPrepareContiguous(replSuffixFile *f, long long offset) {
    long long end = f->base_offset + f->payload_len + f->pending_len;

    if (f->payload_len == 0 && f->pending_len == 0 && f->base_offset != offset) {
        f->base_offset = offset;
        if (!replSuffixWriteHeader(f)) {
            replSuffixMarkBroken();
            return 0;
        }
        end = offset;
    }
    if (offset != end) {
        /* Non-contiguous: drop this ID's payload and start at the new offset. */
        if (!replSuffixEmptyCurrent(f, offset)) return 0;
    }
    return 1;
}

static int replSuffixCommitLength(replSuffixFile *f, size_t len) {
    long long prev = f->payload_len;
    long long new_len = prev + (long long)len;
    f->payload_len = new_len;
    if (f->pending_len >= (long long)len) f->pending_len -= (long long)len;
    /* Keep already-written pending bytes on disk. Header still exposes only
     * committed length so readers never see uncommitted payload. */
    if (ftruncate(f->fd, replSuffixExpectedSize(new_len + f->pending_len)) != 0 ||
        !replSuffixWriteHeader(f)) {
        f->payload_len = prev;
        replSuffixMarkBroken();
        return 0;
    }
    return 1;
}

int replSuffixAppend(const char *replid, long long offset, const char *data, size_t len) {
    if (!suffix.ready || replSuffixDisabled() || !replid || !data || len == 0) return C_ERR;

    replSuffixFile *f = replSuffixFind(replid);
    if (!f) {
        f = replSuffixGetOrCreate(replid, offset, 1);
        if (!f) {
            replSuffixMarkBroken();
            return C_ERR;
        }
    }

    if (!replSuffixPrepareContiguous(f, offset)) return C_ERR;

    long long payload_off = f->payload_len + f->pending_len;
    if (pwrite(f->fd, data, len, replSuffixPayloadFileOff(payload_off)) != (ssize_t)len) {
        replSuffixMarkBroken();
        return C_ERR;
    }

    if (!replSuffixCommitLength(f, len)) return C_ERR;
    replSuffixEnforceCapBatched();
    return C_OK;
}

static size_t replSuffixSpillQueueLimit(void) {
    long long maxb = server.repl_suffix_max_bytes;
    if (maxb <= 0) return 0;
    if (maxb < (long long)REPL_SUFFIX_SPILL_QUEUE_MAX) return (size_t)maxb;
    return REPL_SUFFIX_SPILL_QUEUE_MAX;
}

void replSuffixSpillSetSyncForTest(int on) {
    suffix.spill_sync = on ? 1 : 0;
}

void replSuffixSpillSetDeferBioForTest(int on) {
    suffix.spill_defer_bio = on ? 1 : 0;
}

void replSuffixSpillCompleteDeferredForTest(void) {
    replSuffixSpillChunk *chunk = suffix.spill_inflight;
    while (chunk) {
        if (!atomic_load_explicit(&chunk->done, memory_order_acquire)) replSuffixBioWrite(chunk);
        chunk = chunk->next;
    }
}

size_t replSuffixSpillPending(void) {
    return suffix.spill_pending_bytes;
}

/* Called from BIO worker: write payload bytes; main commits via SpillPoll. */
void replSuffixBioWrite(void *chunk_ptr) {
    replSuffixSpillChunk *chunk = chunk_ptr;
    int fd;

    /* Gap/drop may invalidate before or while we run — do not touch the file. */
    if (atomic_load_explicit(&chunk->epoch, memory_order_acquire) == 0) {
        chunk->status = C_ERR;
        atomic_store_explicit(&chunk->done, 1, memory_order_release);
        return;
    }

    fd = open(chunk->path, O_RDWR);
    if (fd < 0) {
        chunk->status = C_ERR;
    } else if (atomic_load_explicit(&chunk->epoch, memory_order_acquire) == 0) {
        close(fd);
        chunk->status = C_ERR;
    } else {
        if (pwrite(fd, chunk->data, chunk->len, chunk->file_off) != (ssize_t)chunk->len)
            chunk->status = C_ERR;
        else
            chunk->status = C_OK;
        close(fd);
    }
    atomic_store_explicit(&chunk->done, 1, memory_order_release);
}

static void replSuffixSpillChunkFree(replSuffixSpillChunk *chunk) {
    zfree(chunk->data);
    zfree(chunk);
}

static void replSuffixSpillCancelAll(void) {
    replSuffixSpillChunk *chunk = suffix.spill_inflight;
    suffix.spill_pending_bytes = 0;
    suffix.spill_epoch++;
    if (suffix.spill_epoch == 0) suffix.spill_epoch = 1; /* 0 = invalidated */
    for (int i = 0; i < REPL_SUFFIX_MAX_FILES; i++) suffix.files[i].pending_len = 0;
    while (chunk) {
        /* Invalidate commits; Poll frees each chunk once BIO sets done. */
        atomic_store_explicit(&chunk->epoch, 0, memory_order_release);
        chunk = chunk->next;
    }
}

int replSuffixSpill(const char *replid, long long offset, const char *data, size_t len) {
    replSuffixFile *f;
    replSuffixSpillChunk *chunk;
    size_t limit;

    /* Stock fast-path: one integer check, no holds lookup, no alloc. */
    if (!suffix.ready || server.repl_suffix_max_bytes == 0 || suffix.broken) return C_ERR;
    if (!replid || !data || len == 0) return C_ERR;

    limit = replSuffixSpillQueueLimit();
    /* One chunk larger than the bound is always skipped (sync or async). */
    if (len > limit) {
        replSuffixLog(LL_NOTICE, "Replication suffix spill skipped: chunk larger than queue bound");
        return C_ERR;
    }

    f = replSuffixFind(replid);
    if (!f) {
        f = replSuffixGetOrCreate(replid, offset, 1);
        if (!f) {
            replSuffixMarkBroken();
            return C_ERR;
        }
    }
    if (suffix.spill_sync) return replSuffixAppend(replid, offset, data, len);

    /* Gap empty-current may drop this id's pending before we judge queue room. */
    if (!replSuffixPrepareContiguous(f, offset)) return C_ERR;

    if (suffix.spill_pending_bytes + len > limit) {
        replSuffixLog(LL_NOTICE, "Replication suffix spill skipped: queue full");
        return C_ERR;
    }

    chunk = zcalloc(sizeof(*chunk));
    if (!chunk) return C_ERR;
    chunk->data = zmalloc(len);
    if (!chunk->data) {
        zfree(chunk);
        return C_ERR;
    }
    memcpy(chunk->data, data, len);
    memcpy(chunk->replid, replid, CONFIG_RUN_ID_SIZE + 1);
    memcpy(chunk->path, f->path, sizeof(chunk->path));
    chunk->offset = offset;
    chunk->file_off = replSuffixPayloadFileOff(f->payload_len + f->pending_len);
    chunk->len = len;
    atomic_store_explicit(&chunk->epoch, suffix.spill_epoch, memory_order_relaxed);
    atomic_store_explicit(&chunk->done, 0, memory_order_relaxed);
    chunk->status = C_ERR;

    f->pending_len += (long long)len;
    suffix.spill_pending_bytes += len;
    /* FIFO: Poll must commit in offset order when several chunks finish in one
     * pass. Prepend would MarkBroken on the later chunk first. */
    chunk->next = NULL;
    if (!suffix.spill_inflight) {
        suffix.spill_inflight = chunk;
    } else {
        replSuffixSpillChunk *tail = suffix.spill_inflight;
        while (tail->next) tail = tail->next;
        tail->next = chunk;
    }

    if (!suffix.spill_defer_bio) bioCreateReplSuffixSpillJob(chunk);
    return C_OK;
}

void replSuffixSpillPoll(void) {
    replSuffixSpillChunk **pp = &suffix.spill_inflight;

    while (*pp) {
        replSuffixSpillChunk *chunk = *pp;
        uint64_t ep;

        if (!atomic_load_explicit(&chunk->done, memory_order_acquire)) {
            pp = &chunk->next;
            continue;
        }
        *pp = chunk->next;

        ep = atomic_load_explicit(&chunk->epoch, memory_order_relaxed);
        if (ep != 0 && ep == suffix.spill_epoch && chunk->status == C_OK && !suffix.broken) {
            replSuffixFile *f = replSuffixFind(chunk->replid);
            if (f && f->open && chunk->offset == f->base_offset + f->payload_len) {
                if (replSuffixCommitLength(f, chunk->len)) {
                    replSuffixEnforceCapBatched();
                }
            } else {
                /* Still-valid epoch but cannot commit: real desync, not a gap reset. */
                replSuffixMarkBroken();
            }
            if (suffix.spill_pending_bytes >= chunk->len) suffix.spill_pending_bytes -= chunk->len;
        } else if (ep != 0 && ep == suffix.spill_epoch) {
            replSuffixMarkBroken();
            if (suffix.spill_pending_bytes >= chunk->len) suffix.spill_pending_bytes -= chunk->len;
            replSuffixFile *f = replSuffixFind(chunk->replid);
            if (f && f->pending_len >= (long long)chunk->len) f->pending_len -= (long long)chunk->len;
        }
        /* epoch 0 or stale: gap/Drop already dropped pending; just free. */
        replSuffixSpillChunkFree(chunk);
    }
}

static long long replSuffixTotalLength(void) {
    long long total = 0;
    for (int i = 0; i < REPL_SUFFIX_MAX_FILES; i++) {
        if (suffix.files[i].open) total += suffix.files[i].payload_len;
    }
    return total;
}

/* Prefer the open file with the oldest base (lowest offset). */
static replSuffixFile *replSuffixOldestFile(void) {
    replSuffixFile *oldest = NULL;
    for (int i = 0; i < REPL_SUFFIX_MAX_FILES; i++) {
        replSuffixFile *f = &suffix.files[i];
        if (!f->open || f->payload_len <= 0) continue;
        if (!oldest || f->base_offset < oldest->base_offset) oldest = f;
    }
    return oldest;
}

/* Same step sizing EvictOldest uses so Cap batches match rewrite cost. */
static long long replSuffixCapStep(long long maxb, long long over) {
    long long step = maxb / 16;
    if (maxb >= (long long)(16 * 1024 * 1024)) {
        if (step < (long long)(1024 * 1024)) step = (long long)(1024 * 1024);
    } else if (step < 1) {
        step = over > 0 ? over : 1;
    }
    return step;
}

/* Writes f's in-flight chunks from memory and commits them, so a rewrite of f
 * loses none. The worker skips them from here on; one it is already writing
 * puts the same bytes at the same place. Returns 0 if the file is now broken. */
static int replSuffixCommitInflight(replSuffixFile *f) {
    for (replSuffixSpillChunk *chunk = suffix.spill_inflight; chunk; chunk = chunk->next) {
        if (atomic_load_explicit(&chunk->epoch, memory_order_relaxed) != suffix.spill_epoch ||
            memcmp(chunk->replid, f->replid, CONFIG_RUN_ID_SIZE) != 0)
            continue;
        atomic_store_explicit(&chunk->epoch, 0, memory_order_release);
        if (suffix.spill_pending_bytes >= chunk->len) suffix.spill_pending_bytes -= chunk->len;
        if (chunk->offset != f->base_offset + f->payload_len ||
            pwrite(f->fd, chunk->data, chunk->len, chunk->file_off) != (ssize_t)chunk->len ||
            !replSuffixCommitLength(f, chunk->len))
            break;
    }
    if (f->pending_len == 0) return 1;
    replSuffixMarkBroken();
    return 0;
}

long long replSuffixEvictOldest(long long need_bytes) {
    if (!suffix.ready || replSuffixDisabled()) return -1;
    replSuffixFile *f = replSuffixOldestFile();
    if (!f) return -1;
    /* A rewrite drops what is not committed. While a Serve pin is active the
     * rewrite waits for the worker instead (below). */
    if (suffix.pin_count == 0 && f->pending_len > 0 && !replSuffixCommitInflight(f)) return -1;

    long long maxb = server.repl_suffix_max_bytes;
    long long total = replSuffixTotalLength();
    long long free_bytes = maxb > total ? maxb - total : 0;
    long long want_free = need_bytes > 0 ? need_bytes : 0;
    /* Cap counts both ID files. */
    long long over = total > maxb ? total - maxb : 0;
    long long drop = 0;
    long long step;
    if (free_bytes < want_free) drop = want_free - free_bytes;
    if (over > drop) drop = over;
    if (drop <= 0) return -1;

    /* Evict in large steps so at-cap spill does not rewrite the whole file on
     * the main thread once per tiny chunk (would stall SET). */
    step = replSuffixCapStep(maxb, over);
    if (drop < step) drop = step;
    if (drop > f->payload_len) drop = f->payload_len;

    long long new_base = f->base_offset + drop;
    /* Cap floor is Serve pins only. Soft hold retention yields to max-bytes:
     * reclaim past a hold may delete it (SuffixBaseMoved) and a mid-Serve
     * reconnect under Cap pressure may FULL. Pins keep the active reader. */
    long long floor = replSuffixPinFloor();
    /* Rewrite invalidates the whole file's pending tail. While a Serve pin
     * is active that pending can still be the reader's continuation — defer. */
    if (suffix.pin_count != 0 && f->pending_len > 0) return -1;
    if (new_base > floor) new_base = floor;
    if (new_base <= f->base_offset) return -1;
    if (new_base > f->base_offset + f->payload_len) new_base = f->base_offset + f->payload_len;

    long long old_base = f->base_offset;
    if (!replSuffixRewriteFrom(f, new_base)) return -1;
    return f->base_offset != old_base ? f->base_offset : -1;
}

static void replSuffixEnforceCap(void) {
    long long new_base;

    if (server.repl_suffix_max_bytes <= 0 || suffix.broken) return;
    while (replSuffixTotalLength() > server.repl_suffix_max_bytes) {
        new_base = replSuffixEvictOldest(0);
        if (new_base < 0) break;
        replHoldsSuffixBaseMoved(new_base);
    }
}

/* Append / SpillPoll: while pinned, Cap only when a full eviction step of
 * prefix is reclaimable (avoids rewrite amp on every small commit). Unpin and
 * ApplyMaxBytes still call EnforceCap directly for a hard meet. */
static void replSuffixEnforceCapBatched(void) {
    long long maxb, total, over, reclaimable;
    replSuffixFile *f;

    if (suffix.pin_count == 0) {
        replSuffixEnforceCap();
        return;
    }
    maxb = server.repl_suffix_max_bytes;
    if (maxb <= 0 || suffix.broken) return;
    total = replSuffixTotalLength();
    if (total <= maxb) return;
    f = replSuffixOldestFile();
    if (!f) return;
    if (f->pending_len > 0) return; /* EvictOldest would defer anyway */
    reclaimable = replSuffixPinFloor() - f->base_offset;
    over = total - maxb;
    if (reclaimable < replSuffixCapStep(maxb, over)) return;
    replSuffixEnforceCap();
}

/* Apply a CONFIG change to repl-suffix-max-bytes: enable/disable/shrink. */
void replSuffixApplyMaxBytes(void) {
    if (!suffix.ready) return;

    if (server.repl_suffix_max_bytes == 0) {
        /* Stop spill and drop files so a later re-enable cannot HasRange a
         * range that skipped bytes while disabled. */
        replSuffixLog(LL_NOTICE, "Replication suffix disabled: dropping on-disk files");
        replSuffixDrop();
        return;
    }

    /* Enabling after Init skipped open: resolve dir and reopen current IDs. */
    if (!suffix.dir[0]) {
        if (!replSuffixResolveDir(suffix.dir, sizeof(suffix.dir))) return;
        replSuffixOpenCurrentHistory();
    }

    replSuffixEnforceCap();
}

void replSuffixPinMin(long long offset) {
    if (!suffix.ready) return;
    if (suffix.pin_count == suffix.pin_cap) {
        size_t cap = suffix.pin_cap ? suffix.pin_cap * 2 : 4;
        long long *n = zrealloc(suffix.pins, sizeof(long long) * cap);
        if (!n) return;
        suffix.pins = n;
        suffix.pin_cap = cap;
    }
    suffix.pins[suffix.pin_count++] = offset;
}

void replSuffixUnpin(long long offset) {
    if (!suffix.ready || suffix.pin_count == 0) return;
    for (size_t i = 0; i < suffix.pin_count; i++) {
        if (suffix.pins[i] == offset) {
            suffix.pins[i] = suffix.pins[suffix.pin_count - 1];
            suffix.pin_count--;
            /* A shrink may have been blocked by this pin; reclaim now. */
            replSuffixEnforceCap();
            return;
        }
    }
}

/* Serve moves its read cursor forward: update the pin in place so Cap never
 * sees a moment with no floor for this reader (Unpin+PinMin would Cap between
 * and could reclaim past the still-needed cursor under max-bytes pressure).
 * Do not EnforceCap here: per-chunk rewrite under over-Cap is main-thread amp;
 * Cap runs on Append / ApplyMaxBytes / Unpin once the floor has moved. */
void replSuffixPinAdvance(long long old_off, long long new_off) {
    if (!suffix.ready || new_off <= old_off) return;
    for (size_t i = 0; i < suffix.pin_count; i++) {
        if (suffix.pins[i] == old_off) {
            suffix.pins[i] = new_off;
            return;
        }
    }
    /* Old pin missing (should not happen on the Serve path): keep a floor. */
    replSuffixPinMin(new_off);
}

long long replSuffixPinMinOffset(void) {
    if (!suffix.ready || suffix.pin_count == 0) return -1;
    return replSuffixPinFloor();
}

long long replSuffixBaseOffset(void) {
    if (!suffix.ready) return -1;
    replSuffixFile *f = replSuffixPrimary();
    if (!f || !f->open) return -1;
    return f->base_offset;
}

long long replSuffixLength(void) {
    if (!suffix.ready) return 0;
    replSuffixFile *f = replSuffixPrimary();
    if (!f || !f->open) return 0;
    return f->payload_len;
}

int replSuffixIsBroken(void) {
    return suffix.broken;
}
