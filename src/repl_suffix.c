/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "server.h"
#include "endianconv.h"
#include "repl_suffix.h"

#include <fcntl.h>
#include <limits.h>
#include <sys/stat.h>
#include <unistd.h>

/* On-disk layout (little-endian fixed fields, no full-payload CRC):
 *
 *   [header]
 *   [payload: payload_len raw replication-stream bytes]
 *   [index: index_count × (logical_offset, file_offset)]
 *
 * Append commits by writing payload first, rewriting the trailing index, then
 * updating header payload_len / index_count. A crash before the header update
 * leaves size vs payload_len inconsistent → unlink on open (torn → FULL).
 *
 * Sparse index: one entry every REPL_SUFFIX_INDEX_INTERVAL payload bytes
 * (plus an entry at the base). Index inconsistency → unlink.
 */

#define REPL_SUFFIX_MAGIC 0x58534652u /* 'RSFX' */
#define REPL_SUFFIX_VERSION 1u
#define REPL_SUFFIX_INDEX_INTERVAL (64 * 1024)
#define REPL_SUFFIX_MAX_FILES 2
#define REPL_SUFFIX_HDR_SIZE 76
#define REPL_SUFFIX_IDX_SIZE 16

typedef struct {
    int64_t logical_offset;
    int64_t file_offset;
} replSuffixIndexEntry;

typedef struct {
    int fd;
    char path[PATH_MAX];
    char replid[CONFIG_RUN_ID_SIZE + 1];
    long long base_offset;
    long long payload_len; /* committed visible length */
    replSuffixIndexEntry *index;
    uint32_t index_count;
    uint32_t index_cap;
    int open;
} replSuffixFile;

static struct {
    int ready;
    int broken;
    char dir[PATH_MAX];
    replSuffixFile files[REPL_SUFFIX_MAX_FILES];
    long long *pins;
    size_t pin_count;
    size_t pin_cap;
} suffix;

/* -------------------- helpers -------------------- */

static void replSuffixMarkBroken(void) {
    suffix.broken = 1;
}

static int replSuffixDisabled(void) {
    return server.repl_suffix_max_bytes == 0 || suffix.broken;
}

static long long replSuffixPayloadFileOff(long long payload_off) {
    return (long long)REPL_SUFFIX_HDR_SIZE + payload_off;
}

static long long replSuffixIndexFileOff(long long payload_len) {
    return replSuffixPayloadFileOff(payload_len);
}

static long long replSuffixExpectedSize(long long payload_len, uint32_t index_count) {
    return replSuffixIndexFileOff(payload_len) + (long long)index_count * REPL_SUFFIX_IDX_SIZE;
}

static void replSuffixEncodeHeader(unsigned char *buf,
                                   const char *replid,
                                   long long base_offset,
                                   long long payload_len,
                                   uint32_t index_count) {
    uint32_t magic = REPL_SUFFIX_MAGIC;
    uint32_t version = REPL_SUFFIX_VERSION;
    uint32_t reserved = 0;
    int64_t base = base_offset;
    int64_t plen = payload_len;

    memset(buf, 0, REPL_SUFFIX_HDR_SIZE);
    magic = intrev32ifbe(magic);
    version = intrev32ifbe(version);
    base = intrev64ifbe(base);
    plen = intrev64ifbe(plen);
    index_count = intrev32ifbe(index_count);
    reserved = intrev32ifbe(reserved);

    memcpy(buf + 0, &magic, 4);
    memcpy(buf + 4, &version, 4);
    memcpy(buf + 8, replid, CONFIG_RUN_ID_SIZE);
    /* bytes 48..51 pad already zero */
    memcpy(buf + 52, &base, 8);
    memcpy(buf + 60, &plen, 8);
    memcpy(buf + 68, &index_count, 4);
    memcpy(buf + 72, &reserved, 4);
}

static int replSuffixDecodeHeader(const unsigned char *buf,
                                  char *replid,
                                  long long *base_offset,
                                  long long *payload_len,
                                  uint32_t *index_count) {
    uint32_t magic, version, reserved;
    int64_t base, plen;
    uint32_t icount;

    memcpy(&magic, buf + 0, 4);
    memcpy(&version, buf + 4, 4);
    memcpy(replid, buf + 8, CONFIG_RUN_ID_SIZE);
    replid[CONFIG_RUN_ID_SIZE] = '\0';
    memcpy(&base, buf + 52, 8);
    memcpy(&plen, buf + 60, 8);
    memcpy(&icount, buf + 68, 4);
    memcpy(&reserved, buf + 72, 4);
    UNUSED(reserved);

    magic = intrev32ifbe(magic);
    version = intrev32ifbe(version);
    base = intrev64ifbe(base);
    plen = intrev64ifbe(plen);
    icount = intrev32ifbe(icount);

    if (magic != REPL_SUFFIX_MAGIC || version != REPL_SUFFIX_VERSION) return 0;
    if (plen < 0 || base < 0) return 0;
    *base_offset = base;
    *payload_len = plen;
    *index_count = icount;
    return 1;
}

static void replSuffixEncodeIndexEntry(unsigned char *buf, const replSuffixIndexEntry *e) {
    int64_t logical = intrev64ifbe(e->logical_offset);
    int64_t fileoff = intrev64ifbe(e->file_offset);
    memcpy(buf, &logical, 8);
    memcpy(buf + 8, &fileoff, 8);
}

static void replSuffixDecodeIndexEntry(const unsigned char *buf, replSuffixIndexEntry *e) {
    int64_t logical, fileoff;
    memcpy(&logical, buf, 8);
    memcpy(&fileoff, buf + 8, 8);
    e->logical_offset = intrev64ifbe(logical);
    e->file_offset = intrev64ifbe(fileoff);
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
    char cwd[PATH_MAX];
    if (getcwd(cwd, sizeof(cwd)) == NULL) return 0;
    size_t cwdlen = strlen(cwd);
    /* cwd + "/repl-suffix" */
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

static void replSuffixFileReset(replSuffixFile *f) {
    if (f->fd >= 0) {
        close(f->fd);
        f->fd = -1;
    }
    zfree(f->index);
    memset(f, 0, sizeof(*f));
    f->fd = -1;
    f->base_offset = -1;
}

static int replSuffixEnsureIndexCap(replSuffixFile *f, uint32_t need) {
    if (f->index_cap >= need) return 1;
    uint32_t cap = f->index_cap ? f->index_cap : 8;
    while (cap < need) {
        if (cap > UINT32_MAX / 2) return 0;
        cap *= 2;
    }
    replSuffixIndexEntry *n = zrealloc(f->index, sizeof(*n) * cap);
    if (!n) return 0;
    f->index = n;
    f->index_cap = cap;
    return 1;
}

static int replSuffixValidateIndex(replSuffixFile *f) {
    if (f->payload_len == 0) return f->index_count == 0;
    if (f->index_count == 0) return 0;
    if (f->index[0].logical_offset != f->base_offset) return 0;
    if (f->index[0].file_offset != REPL_SUFFIX_HDR_SIZE) return 0;

    for (uint32_t i = 0; i < f->index_count; i++) {
        long long logical = f->index[i].logical_offset;
        long long fileoff = f->index[i].file_offset;
        long long payload_off = logical - f->base_offset;
        if (payload_off < 0 || payload_off >= f->payload_len) return 0;
        if (fileoff != replSuffixPayloadFileOff(payload_off)) return 0;
        if (i > 0) {
            long long prev = f->index[i - 1].logical_offset;
            if (logical <= prev) return 0;
            if (logical - prev > REPL_SUFFIX_INDEX_INTERVAL) return 0;
        }
    }
    /* Last index must cover within one interval of the end. */
    long long last = f->index[f->index_count - 1].logical_offset;
    long long end = f->base_offset + f->payload_len;
    if (end - last > REPL_SUFFIX_INDEX_INTERVAL) return 0;
    return 1;
}

static int replSuffixWriteHeader(replSuffixFile *f) {
    unsigned char buf[REPL_SUFFIX_HDR_SIZE];
    replSuffixEncodeHeader(buf, f->replid, f->base_offset, f->payload_len, f->index_count);
    if (pwrite(f->fd, buf, REPL_SUFFIX_HDR_SIZE, 0) != REPL_SUFFIX_HDR_SIZE) return 0;
    return 1;
}

static int replSuffixWriteIndex(replSuffixFile *f) {
    long long off = replSuffixIndexFileOff(f->payload_len);
    for (uint32_t i = 0; i < f->index_count; i++) {
        unsigned char buf[REPL_SUFFIX_IDX_SIZE];
        replSuffixEncodeIndexEntry(buf, &f->index[i]);
        if (pwrite(f->fd, buf, REPL_SUFFIX_IDX_SIZE, off) != REPL_SUFFIX_IDX_SIZE) return 0;
        off += REPL_SUFFIX_IDX_SIZE;
    }
    if (ftruncate(f->fd, replSuffixExpectedSize(f->payload_len, f->index_count)) != 0) return 0;
    return 1;
}

static int replSuffixRebuildIndex(replSuffixFile *f) {
    f->index_count = 0;
    if (f->payload_len == 0) return 1;
    if (!replSuffixEnsureIndexCap(f, 1)) return 0;

    long long logical = f->base_offset;
    long long end = f->base_offset + f->payload_len;
    while (logical < end) {
        if (!replSuffixEnsureIndexCap(f, f->index_count + 1)) return 0;
        f->index[f->index_count].logical_offset = logical;
        f->index[f->index_count].file_offset = replSuffixPayloadFileOff(logical - f->base_offset);
        f->index_count++;
        if (end - logical <= REPL_SUFFIX_INDEX_INTERVAL) break;
        logical += REPL_SUFFIX_INDEX_INTERVAL;
    }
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
    uint32_t icount;
    struct stat st;

    f->fd = open(f->path, O_RDWR);
    if (f->fd < 0) return 0;
    if (fstat(f->fd, &st) != 0) goto bad;
    if (st.st_size < REPL_SUFFIX_HDR_SIZE) goto bad;
    if (!replSuffixReadFully(f->fd, hdr, REPL_SUFFIX_HDR_SIZE, 0)) goto bad;
    if (!replSuffixDecodeHeader(hdr, replid, &base, &plen, &icount)) goto bad;
    if (memcmp(replid, f->replid, CONFIG_RUN_ID_SIZE) != 0) goto bad;
    if (st.st_size != replSuffixExpectedSize(plen, icount)) goto bad;

    f->base_offset = base;
    f->payload_len = plen;
    f->index_count = 0;
    if (icount) {
        if (!replSuffixEnsureIndexCap(f, icount)) goto bad;
        long long ioff = replSuffixIndexFileOff(plen);
        for (uint32_t i = 0; i < icount; i++) {
            unsigned char buf[REPL_SUFFIX_IDX_SIZE];
            if (!replSuffixReadFully(f->fd, buf, REPL_SUFFIX_IDX_SIZE, ioff + (long long)i * REPL_SUFFIX_IDX_SIZE))
                goto bad;
            replSuffixDecodeIndexEntry(buf, &f->index[i]);
        }
        f->index_count = icount;
    }
    if (!replSuffixValidateIndex(f)) goto bad;
    f->open = 1;
    return 1;

bad:
    close(f->fd);
    f->fd = -1;
    replSuffixUnlinkPath(f->path);
    zfree(f->index);
    f->index = NULL;
    f->index_cap = 0;
    f->index_count = 0;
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
    f->index_count = 0;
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

static replSuffixFile *replSuffixGetOrCreate(const char *replid, long long base_offset, int create) {
    replSuffixFile *f = replSuffixFind(replid);
    if (f) return f;
    if (!create) return NULL;
    if (!replSuffixEnsureDir()) return NULL;

    f = replSuffixSlot();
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

    /* Binary search last index entry with logical_offset <= offset. */
    uint32_t lo = 0, hi = f->index_count;
    while (lo + 1 < hi) {
        uint32_t mid = lo + (hi - lo) / 2;
        if (f->index[mid].logical_offset <= offset)
            lo = mid;
        else
            hi = mid;
    }
    long long base_logical = f->index[lo].logical_offset;
    long long base_file = f->index[lo].file_offset;
    *file_off = base_file + (offset - base_logical);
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

    if (!replSuffixRebuildIndex(&nf)) goto err;
    if (!replSuffixWriteHeader(&nf)) goto err;
    if (!replSuffixWriteIndex(&nf)) goto err;

    /* Swap onto the live path. */
    close(f->fd);
    f->fd = -1;
    if (rename(tmppath, f->path) != 0) goto err;
    zfree(f->index);
    f->index = nf.index;
    f->index_cap = nf.index_cap;
    f->index_count = nf.index_count;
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
    zfree(nf.index);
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

    /* Disabled: no mkdir / no open (stock path). */
    if (server.repl_suffix_max_bytes == 0) return;

    if (!replSuffixResolveDir(suffix.dir, sizeof(suffix.dir))) return;

    /* Open existing files for current history if present; torn → unlink. */
    if (server.replid[0]) {
        replSuffixFile *f = &suffix.files[0];
        memcpy(f->replid, server.replid, CONFIG_RUN_ID_SIZE + 1);
        if (replSuffixPathFor(suffix.dir, f->replid, f->path, sizeof(f->path)) &&
            access(f->path, F_OK) == 0) {
            (void)replSuffixOpenExisting(f);
        }
    }
    if (server.replid2[0] && server.second_replid_offset >= 0 &&
        memcmp(server.replid2, server.replid, CONFIG_RUN_ID_SIZE) != 0) {
        replSuffixFile *f = &suffix.files[1];
        memcpy(f->replid, server.replid2, CONFIG_RUN_ID_SIZE + 1);
        if (replSuffixPathFor(suffix.dir, f->replid, f->path, sizeof(f->path)) &&
            access(f->path, F_OK) == 0) {
            (void)replSuffixOpenExisting(f);
        }
    }
}

void replSuffixShutdown(void) {
    if (!suffix.ready) return;
    for (int i = 0; i < REPL_SUFFIX_MAX_FILES; i++) {
        if (suffix.files[i].fd >= 0) {
            /* Best-effort durability on clean shutdown only. */
            fsync(suffix.files[i].fd);
        }
        replSuffixFileReset(&suffix.files[i]);
    }
    zfree(suffix.pins);
    memset(&suffix, 0, sizeof(suffix));
    for (int i = 0; i < REPL_SUFFIX_MAX_FILES; i++) {
        suffix.files[i].fd = -1;
        suffix.files[i].base_offset = -1;
    }
}

void replSuffixDrop(void) {
    if (!suffix.ready) return;
    for (int i = 0; i < REPL_SUFFIX_MAX_FILES; i++) {
        if (suffix.files[i].path[0]) replSuffixUnlinkPath(suffix.files[i].path);
        replSuffixFileReset(&suffix.files[i]);
    }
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

long long replSuffixRead(const char *replid, long long offset, char *buf, long long len) {
    if (!suffix.ready || replSuffixDisabled() || !replid || !buf || len <= 0) return -1;
    replSuffixFile *f = replSuffixFind(replid);
    if (!f || !f->open) return -1;
    if (offset < f->base_offset) return -1;
    if (offset >= f->base_offset + f->payload_len) return 0;

    long long available = (f->base_offset + f->payload_len) - offset;
    long long toread = len < available ? len : available;
    long long file_off;
    if (!replSuffixSeekPayload(f, offset, &file_off)) return -1;
    if (!replSuffixReadFully(f->fd, buf, (size_t)toread, file_off)) {
        replSuffixMarkBroken();
        return -1;
    }
    return toread;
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

    long long orig_base = f->base_offset;
    long long end = f->base_offset + f->payload_len;

    /* Empty file may adopt a new base, but the on-disk header must match
     * memory before any payload write (and stay matched if we abort). */
    if (f->payload_len == 0 && f->base_offset != offset) {
        f->base_offset = offset;
        end = offset;
        if (!replSuffixWriteHeader(f)) {
            f->base_offset = orig_base;
            replSuffixMarkBroken();
            return C_ERR;
        }
    }
    if (offset != end) return C_ERR; /* Must be contiguous. */

    long long payload_off = f->payload_len;
    if (pwrite(f->fd, data, len, replSuffixPayloadFileOff(payload_off)) != (ssize_t)len) {
        replSuffixMarkBroken();
        return C_ERR;
    }

    long long new_len = f->payload_len + (long long)len;
    /* Ensure index covers [base, base+new_len). */
    if (f->index_count == 0) {
        if (!replSuffixEnsureIndexCap(f, 1)) {
            replSuffixMarkBroken();
            return C_ERR;
        }
        f->index[0].logical_offset = f->base_offset;
        f->index[0].file_offset = REPL_SUFFIX_HDR_SIZE;
        f->index_count = 1;
    }
    long long next_idx_logical = f->index[f->index_count - 1].logical_offset + REPL_SUFFIX_INDEX_INTERVAL;
    long long new_end = f->base_offset + new_len;
    while (next_idx_logical < new_end) {
        if (!replSuffixEnsureIndexCap(f, f->index_count + 1)) {
            replSuffixMarkBroken();
            return C_ERR;
        }
        f->index[f->index_count].logical_offset = next_idx_logical;
        f->index[f->index_count].file_offset = replSuffixPayloadFileOff(next_idx_logical - f->base_offset);
        f->index_count++;
        next_idx_logical += REPL_SUFFIX_INDEX_INTERVAL;
    }

    /* Commit: rewrite index at new end, then publish length in the header. */
    f->payload_len = new_len;
    if (!replSuffixWriteIndex(f) || !replSuffixWriteHeader(f)) {
        /* Roll back the in-memory length so Contains cannot see uncommitted.
         * Base was already synced to disk when the empty file adopted it. */
        f->payload_len = payload_off;
        replSuffixMarkBroken();
        return C_ERR;
    }
    return C_OK;
}

long long replSuffixEvictOldest(long long need_bytes) {
    if (!suffix.ready || replSuffixDisabled()) return -1;
    replSuffixFile *f = replSuffixPrimary();
    if (!f || !f->open || f->payload_len <= 0) return -1;

    long long maxb = server.repl_suffix_max_bytes;
    long long free_bytes = maxb > f->payload_len ? maxb - f->payload_len : 0;
    long long want_free = need_bytes > 0 ? need_bytes : 0;
    /* Also enforce the cap when over size. */
    long long over = f->payload_len > maxb ? f->payload_len - maxb : 0;
    long long drop = 0;
    if (free_bytes < want_free) drop = want_free - free_bytes;
    if (over > drop) drop = over;
    if (drop <= 0) return -1;
    if (drop > f->payload_len) drop = f->payload_len;

    long long new_base = f->base_offset + drop;
    long long floor = replSuffixPinFloor();
    if (new_base > floor) new_base = floor;
    if (new_base <= f->base_offset) return -1;
    if (new_base > f->base_offset + f->payload_len) new_base = f->base_offset + f->payload_len;

    long long old_base = f->base_offset;
    if (!replSuffixRewriteFrom(f, new_base)) return -1;
    return f->base_offset != old_base ? f->base_offset : -1;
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
            return;
        }
    }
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
