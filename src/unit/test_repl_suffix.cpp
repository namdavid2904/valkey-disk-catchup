/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "generated_wrappers.hpp"

#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <string>
#include <sys/stat.h>
#include <unistd.h>
#include <vector>

extern "C" {
#include "repl_suffix.h"
#include "server.h"
#include "util.h"
}

static const char *ID_A = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
static const char *ID_B = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

class ReplSuffixTest : public ::testing::Test {
  protected:
    char tmpdir[256];
    char *saved_dir;
    long long saved_max;
    char saved_replid[CONFIG_RUN_ID_SIZE + 1];
    char saved_replid2[CONFIG_RUN_ID_SIZE + 1];
    long long saved_second_off;

    void SetUp() override {
        saved_dir = server.repl_suffix_dir;
        saved_max = server.repl_suffix_max_bytes;
        memcpy(saved_replid, server.replid, CONFIG_RUN_ID_SIZE + 1);
        memcpy(saved_replid2, server.replid2, CONFIG_RUN_ID_SIZE + 1);
        saved_second_off = server.second_replid_offset;

        snprintf(tmpdir, sizeof(tmpdir), "/tmp/repl-suffix-test-%d", (int)getpid());
        ASSERT_EQ(0, mkdir(tmpdir, 0755));

        server.repl_suffix_dir = tmpdir;
        server.repl_suffix_max_bytes = 1024 * 1024; /* 1 MiB */
        memcpy(server.replid, ID_A, CONFIG_RUN_ID_SIZE + 1);
        memset(server.replid2, '0', CONFIG_RUN_ID_SIZE);
        server.replid2[CONFIG_RUN_ID_SIZE] = '\0';
        server.second_replid_offset = -1;

        replSuffixShutdown();
        replSuffixInit();
        replSuffixSpillSetSyncForTest(1);
    }

    void TearDown() override {
        replSuffixSpillCompleteDeferredForTest();
        replSuffixSpillPoll();
        replSuffixDrop();
        replSuffixShutdown();

        dirRemove(tmpdir);

        server.repl_suffix_dir = saved_dir;
        server.repl_suffix_max_bytes = saved_max;
        memcpy(server.replid, saved_replid, CONFIG_RUN_ID_SIZE + 1);
        memcpy(server.replid2, saved_replid2, CONFIG_RUN_ID_SIZE + 1);
        server.second_replid_offset = saved_second_off;
    }

    std::string pathFor(const char *replid) {
        return std::string(tmpdir) + "/suffix-" + replid + ".dat";
    }
};

TEST_F(ReplSuffixTest, DisabledMeansEmpty) {
    server.repl_suffix_max_bytes = 0;
    replSuffixShutdown();
    replSuffixInit();

    EXPECT_EQ(0, replSuffixContains(ID_A, 0));
    EXPECT_EQ(-1, replSuffixRead(ID_A, 0, nullptr, 1));
    EXPECT_EQ(C_ERR, replSuffixAppend(ID_A, 100, "x", 1));
    EXPECT_EQ(-1, replSuffixBaseOffset());
    EXPECT_EQ(0, replSuffixLength());
    EXPECT_EQ(0, replSuffixIsBroken());
}

TEST_F(ReplSuffixTest, AppendContainsAndRead) {
    const char *payload = "hello-replication-stream-bytes";
    size_t len = strlen(payload);
    long long base = 1000;

    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, base, payload, len));
    EXPECT_EQ(base, replSuffixBaseOffset());
    EXPECT_EQ((long long)len, replSuffixLength());
    EXPECT_TRUE(replSuffixContains(ID_A, base));
    EXPECT_TRUE(replSuffixContains(ID_A, base + (long long)len - 1));
    EXPECT_FALSE(replSuffixContains(ID_A, base - 1));
    EXPECT_FALSE(replSuffixContains(ID_A, base + (long long)len));
    EXPECT_FALSE(replSuffixContains(ID_B, base));

    char buf[64];
    memset(buf, 0, sizeof(buf));
    EXPECT_EQ((long long)len, replSuffixRead(ID_A, base, buf, sizeof(buf)));
    EXPECT_STREQ(payload, buf);

    /* Read a middle slice. */
    memset(buf, 0, sizeof(buf));
    EXPECT_EQ(5, replSuffixRead(ID_A, base + 6, buf, 5));
    EXPECT_EQ(0, memcmp(buf, payload + 6, 5));

    /* At end → 0 (suffix EOF only; Serve owns continuity). */
    EXPECT_EQ(0, replSuffixRead(ID_A, base + (long long)len, buf, 8));
    /* Before base → -1. */
    EXPECT_EQ(-1, replSuffixRead(ID_A, base - 1, buf, 8));
}

TEST_F(ReplSuffixTest, GapEmptiesCurrentFile) {
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 10, "abcd", 4));
    /* Gap: empty current file, then start at the new offset. */
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 20, "xxxx", 4));
    EXPECT_EQ(20, replSuffixBaseOffset());
    EXPECT_EQ(4, replSuffixLength());
    EXPECT_FALSE(replSuffixContains(ID_A, 10));
    EXPECT_TRUE(replSuffixContains(ID_A, 20));

    char buf[16];
    memset(buf, 0, sizeof(buf));
    EXPECT_EQ(4, replSuffixRead(ID_A, 20, buf, sizeof(buf)));
    EXPECT_STREQ("xxxx", buf);

    /* Contiguous after gap still works. */
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 24, "efgh", 4));
    EXPECT_EQ(8, replSuffixLength());
}

TEST_F(ReplSuffixTest, SpillDisabledFastPath) {
    server.repl_suffix_max_bytes = 0;
    EXPECT_EQ(C_ERR, replSuffixSpill(ID_A, 0, "x", 1));
    EXPECT_EQ(0u, replSuffixSpillPending());
}

TEST_F(ReplSuffixTest, SpillSyncAndQueueBound) {
    server.repl_suffix_max_bytes = 100;
    replSuffixShutdown();
    replSuffixInit();
    replSuffixSpillSetSyncForTest(1);

    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 0, "hello-spill", 11));
    EXPECT_EQ(0u, replSuffixSpillPending()); /* sync commits immediately */
    EXPECT_TRUE(replSuffixContains(ID_A, 0));

    /* Single chunk larger than the queue bound is skipped. */
    std::vector<char> big(200, 'Z');
    EXPECT_EQ(C_ERR, replSuffixSpill(ID_A, 11, big.data(), big.size()));
    EXPECT_EQ(11, replSuffixLength());
}

/* Feature on: gap while a spill chunk is in flight must not MarkBroken.
 * Empty-current unlinks+recreates so a late BIO pwrite cannot hit the live inode. */
TEST_F(ReplSuffixTest, GapInvalidatesInflightSpill) {
    server.repl_suffix_max_bytes = 1024;
    replSuffixShutdown();
    replSuffixInit();
    replSuffixSpillSetSyncForTest(0);
    replSuffixSpillSetDeferBioForTest(1);

    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 0, "aaaa", 4));
    EXPECT_EQ(4u, replSuffixSpillPending());
    EXPECT_EQ(0, replSuffixLength()); /* not committed yet */

    /* Hold the old inode open so unlink+create cannot recycle its number
     * (common on Linux and what broke this assert on 32-bit CI). */
    int hold_fd = open(pathFor(ID_A).c_str(), O_RDONLY);
    ASSERT_GE(hold_fd, 0);
    struct stat st_old;
    ASSERT_EQ(0, fstat(hold_fd, &st_old));

    /* Gap: empty-current invalidates the pending chunk, then queues new bytes. */
    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 20, "xxxx", 4));
    EXPECT_EQ(20, replSuffixBaseOffset());

    struct stat st_new;
    ASSERT_EQ(0, stat(pathFor(ID_A).c_str(), &st_new));
    EXPECT_TRUE(st_old.st_ino != st_new.st_ino || st_old.st_dev != st_new.st_dev);
    close(hold_fd);

    replSuffixSpillCompleteDeferredForTest();
    replSuffixSpillPoll();

    EXPECT_EQ(0, replSuffixIsBroken());
    EXPECT_EQ(0u, replSuffixSpillPending());
    EXPECT_EQ(20, replSuffixBaseOffset());
    EXPECT_EQ(4, replSuffixLength());
    EXPECT_FALSE(replSuffixContains(ID_A, 0));
    EXPECT_TRUE(replSuffixContains(ID_A, 20));

    char buf[8];
    memset(buf, 0, sizeof(buf));
    EXPECT_EQ(4, replSuffixRead(ID_A, 20, buf, sizeof(buf)));
    EXPECT_STREQ("xxxx", buf);
}

/* Queue-full skip then later gap with in-flight: still must not MarkBroken. */
TEST_F(ReplSuffixTest, QueueFullThenGapInvalidatesInflight) {
    server.repl_suffix_max_bytes = 100;
    replSuffixShutdown();
    replSuffixInit();
    replSuffixSpillSetSyncForTest(0);
    replSuffixSpillSetDeferBioForTest(1);

    std::vector<char> a(50, 'a');
    std::vector<char> b(50, 'b');
    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 0, a.data(), a.size()));
    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 50, b.data(), b.size()));
    EXPECT_EQ(100u, replSuffixSpillPending());
    EXPECT_EQ(C_ERR, replSuffixSpill(ID_A, 100, "x", 1)); /* skip-on-full */

    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 200, "zzzz", 4)); /* gap reset */
    replSuffixSpillCompleteDeferredForTest();
    replSuffixSpillPoll();

    EXPECT_EQ(0, replSuffixIsBroken());
    EXPECT_EQ(0u, replSuffixSpillPending());
    EXPECT_EQ(200, replSuffixBaseOffset());
    EXPECT_EQ(4, replSuffixLength());
}

/* Commit must not ftruncate away later BIO chunks (would zero-fill on extend). */
TEST_F(ReplSuffixTest, CommitKeepsPendingBytesOnDisk) {
    server.repl_suffix_max_bytes = 1024;
    replSuffixShutdown();
    replSuffixInit();
    replSuffixSpillSetSyncForTest(0);
    replSuffixSpillSetDeferBioForTest(1);

    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 0, "AAAA", 4));
    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 4, "BBBB", 4));
    replSuffixSpillCompleteDeferredForTest();
    replSuffixSpillPoll();

    EXPECT_EQ(0, replSuffixIsBroken());
    EXPECT_EQ(8, replSuffixLength());
    char buf[8];
    memset(buf, 0, sizeof(buf));
    EXPECT_EQ(4, replSuffixRead(ID_A, 4, buf, 4));
    EXPECT_EQ(0, memcmp(buf, "BBBB", 4));
}

/* Feature on: sync spill past max-bytes must evict. */
TEST_F(ReplSuffixTest, CapEnforcedOnSpillCommit) {
    server.repl_suffix_max_bytes = 10;
    replSuffixShutdown();
    replSuffixInit();
    replSuffixSpillSetSyncForTest(1);

    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 0, "0123456789", 10));
    EXPECT_EQ(10, replSuffixLength());

    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 10, "ABCDE", 5));
    EXPECT_LE(replSuffixLength(), 10);
    EXPECT_EQ(0, replSuffixIsBroken());
    EXPECT_TRUE(replSuffixContains(ID_A, replSuffixBaseOffset()));
    EXPECT_FALSE(replSuffixContains(ID_A, 0));
}

/* Feature on: async commit path also enforces the cap.
 * Queue bound is min(16MiB, max-bytes), so commit the first chunk before
 * queueing more past the cap. */
TEST_F(ReplSuffixTest, CapEnforcedOnAsyncSpillPoll) {
    server.repl_suffix_max_bytes = 10;
    replSuffixShutdown();
    replSuffixInit();
    replSuffixSpillSetSyncForTest(0);
    replSuffixSpillSetDeferBioForTest(1);

    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 0, "01234567", 8));
    replSuffixSpillCompleteDeferredForTest();
    replSuffixSpillPoll();
    EXPECT_EQ(8, replSuffixLength());

    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 8, "ABCDE", 5));
    replSuffixSpillCompleteDeferredForTest();
    replSuffixSpillPoll();

    EXPECT_EQ(0, replSuffixIsBroken());
    EXPECT_EQ(0u, replSuffixSpillPending());
    EXPECT_LE(replSuffixLength(), 10);
    EXPECT_FALSE(replSuffixContains(ID_A, 0));
}

/* A commit that goes over the cap while later chunks are still on their way to
 * the file must not cost those chunks: the file keeps its newest max-bytes. */
TEST_F(ReplSuffixTest, CapEvictionKeepsInflightSpill) {
    server.repl_suffix_max_bytes = 16;
    replSuffixShutdown();
    replSuffixInit();
    replSuffixSpillSetSyncForTest(0);
    replSuffixSpillSetDeferBioForTest(1);

    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 0, "0123456789ab", 12));
    replSuffixSpillCompleteDeferredForTest();
    replSuffixSpillPoll();
    ASSERT_EQ(12, replSuffixLength());

    /* The first is written, the second still queued, when the first commits. */
    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 12, "cdefghij", 8));
    replSuffixSpillCompleteDeferredForTest();
    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 20, "KLMN", 4));
    replSuffixSpillPoll();
    replSuffixSpillCompleteDeferredForTest();
    replSuffixSpillPoll();

    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 24, "OPQR", 4));
    replSuffixSpillCompleteDeferredForTest();
    replSuffixSpillPoll();

    EXPECT_EQ(0, replSuffixIsBroken());
    EXPECT_EQ(0u, replSuffixSpillPending());
    EXPECT_EQ(12, replSuffixBaseOffset());
    EXPECT_EQ(16, replSuffixLength());
    char buf[17];
    memset(buf, 0, sizeof(buf));
    EXPECT_EQ(16, replSuffixRead(ID_A, 12, buf, 16));
    EXPECT_STREQ("cdefghijKLMNOPQR", buf);
}

/* BIO write failure (missing file) → broken, not a silent success. */
TEST_F(ReplSuffixTest, BioWriteFailureMarksBroken) {
    server.repl_suffix_max_bytes = 1024;
    replSuffixShutdown();
    replSuffixInit();
    replSuffixSpillSetSyncForTest(0);
    replSuffixSpillSetDeferBioForTest(1);

    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 0, "abcd", 4));
    ASSERT_EQ(0, unlink(pathFor(ID_A).c_str()));

    replSuffixSpillCompleteDeferredForTest();
    replSuffixSpillPoll();

    EXPECT_NE(0, replSuffixIsBroken());
    EXPECT_EQ(0u, replSuffixSpillPending());
}

/* Serve must wait at committed EOF while BIO pending — not treat as a gap. */
TEST_F(ReplSuffixTest, AwaitingSpillAtCommittedEnd) {
    server.repl_suffix_max_bytes = 1024;
    replSuffixShutdown();
    replSuffixInit();
    replSuffixSpillSetSyncForTest(0);
    replSuffixSpillSetDeferBioForTest(1);

    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 100, "abcd", 4));
    EXPECT_EQ(4u, replSuffixSpillPending());
    EXPECT_FALSE(replSuffixContains(ID_A, 100)); /* not committed yet */
    /* No committed end yet (empty/new file with pending only): await at 100. */
    EXPECT_EQ(1, replSuffixAwaitingSpill(ID_A, 100));

    replSuffixSpillCompleteDeferredForTest();
    replSuffixSpillPoll();
    EXPECT_TRUE(replSuffixContains(ID_A, 100));
    EXPECT_EQ(0, replSuffixAwaitingSpill(ID_A, 100));
    EXPECT_EQ(0, replSuffixAwaitingSpill(ID_A, 104)); /* true EOF, no pending */

    /* Second chunk deferred while first is committed: await at new end. */
    replSuffixSpillSetDeferBioForTest(1);
    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 104, "efgh", 4));
    EXPECT_EQ(1, replSuffixAwaitingSpill(ID_A, 104));
    EXPECT_EQ(0, replSuffixAwaitingSpill(ID_A, 100)); /* already committed */
    replSuffixSpillCompleteDeferredForTest();
    replSuffixSpillPoll();
    EXPECT_EQ(0, replSuffixAwaitingSpill(ID_A, 104));
}

/* Claimed id may end at the cursor with no pending while the other history
 * file still has an in-flight write there — must not miss that await. */
TEST_F(ReplSuffixTest, AwaitingSpillChecksBothHistoryFiles) {
    memcpy(server.replid, ID_B, CONFIG_RUN_ID_SIZE + 1);
    memcpy(server.replid2, ID_A, CONFIG_RUN_ID_SIZE + 1);
    server.second_replid_offset = 500;
    server.repl_suffix_max_bytes = 1024;
    replSuffixShutdown();
    replSuffixInit();
    replSuffixSpillSetSyncForTest(1);

    /* ID_A (replid2) committed through 104; no pending on that file. */
    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 100, "abcd", 4));
    EXPECT_TRUE(replSuffixContains(ID_A, 100));

    /* Pending spill under primary id (ID_B) at the same cursor. */
    replSuffixSpillSetSyncForTest(0);
    replSuffixSpillSetDeferBioForTest(1);
    ASSERT_EQ(C_OK, replSuffixSpill(ID_B, 104, "efgh", 4));
    EXPECT_EQ(1, replSuffixAwaitingSpill(ID_A, 104));

    replSuffixSpillCompleteDeferredForTest();
    replSuffixSpillPoll();
    EXPECT_EQ(0, replSuffixAwaitingSpill(ID_A, 104));
}

/* Drop while chunks are deferred: pending cleared, no broken on late complete. */
TEST_F(ReplSuffixTest, DropInvalidatesDeferredSpill) {
    server.repl_suffix_max_bytes = 1024;
    replSuffixShutdown();
    replSuffixInit();
    replSuffixSpillSetSyncForTest(0);
    replSuffixSpillSetDeferBioForTest(1);

    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 0, "abcd", 4));
    EXPECT_EQ(4u, replSuffixSpillPending());
    replSuffixDrop();
    EXPECT_EQ(0u, replSuffixSpillPending());

    replSuffixSpillCompleteDeferredForTest();
    replSuffixSpillPoll();
    EXPECT_EQ(0, replSuffixIsBroken());
}

/* H: trim spills under primary id only; Read(replid2) still finds bytes. */
TEST_F(ReplSuffixTest, ReadFallsBackAcrossHistoryIds) {
    memcpy(server.replid, ID_B, CONFIG_RUN_ID_SIZE + 1);
    memcpy(server.replid2, ID_A, CONFIG_RUN_ID_SIZE + 1);
    server.second_replid_offset = 500;
    replSuffixShutdown();
    replSuffixInit();
    replSuffixSpillSetSyncForTest(1);

    /* Same as trim: always spill server.replid (ID_B). */
    ASSERT_EQ(C_OK, replSuffixSpill(server.replid, 100, "hello", 5));
    EXPECT_TRUE(replSuffixContains(ID_B, 100));
    EXPECT_FALSE(replSuffixContains(ID_A, 100)); /* Contains stays strict */
    EXPECT_EQ(1, replSuffixHasRange(100));

    char buf[8];
    memset(buf, 0, sizeof(buf));
    EXPECT_EQ(5, replSuffixRead(ID_A, 100, buf, sizeof(buf)));
    EXPECT_STREQ("hello", buf);

    /* Foreign id must not see history bytes. */
    static const char *ID_C = "cccccccccccccccccccccccccccccccccccccccc";
    EXPECT_EQ(-1, replSuffixRead(ID_C, 100, buf, sizeof(buf)));
}

TEST_F(ReplSuffixTest, TornFileUnlinkedOnOpen) {
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 50, "payload-data", 12));
    std::string path = pathFor(ID_A);
    replSuffixShutdown();

    /* Truncate to a torn size (header claims more than file has). */
    ASSERT_EQ(0, truncate(path.c_str(), 40));

    replSuffixInit();
    EXPECT_FALSE(replSuffixContains(ID_A, 50));
    EXPECT_EQ(-1, replSuffixBaseOffset());
    EXPECT_NE(0, access(path.c_str(), F_OK)); /* torn file was unlinked */
}

TEST_F(ReplSuffixTest, BadMagicUnlinkedOnOpen) {
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 1, "xyz", 3));
    std::string path = pathFor(ID_A);
    replSuffixShutdown();

    int fd = open(path.c_str(), O_RDWR);
    ASSERT_GE(fd, 0);
    uint32_t bad = 0xdeadbeef;
    ASSERT_EQ(4, pwrite(fd, &bad, 4, 0));
    close(fd);

    replSuffixInit();
    EXPECT_FALSE(replSuffixContains(ID_A, 1));
    EXPECT_NE(0, access(path.c_str(), F_OK));
}

TEST_F(ReplSuffixTest, CommittedLengthSurvivesReopen) {
    const char *p1 = "first-chunk-aaaa";
    const char *p2 = "second-chunk-bbb";
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 200, p1, strlen(p1)));
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 200 + (long long)strlen(p1), p2, strlen(p2)));
    long long len = replSuffixLength();
    long long base = replSuffixBaseOffset();
    replSuffixShutdown();

    replSuffixInit();
    EXPECT_EQ(base, replSuffixBaseOffset());
    EXPECT_EQ(len, replSuffixLength());
    EXPECT_TRUE(replSuffixContains(ID_A, base));

    std::string want = std::string(p1) + p2;
    std::vector<char> buf(want.size() + 1);
    EXPECT_EQ((long long)want.size(), replSuffixRead(ID_A, base, buf.data(), want.size()));
    buf[want.size()] = '\0';
    EXPECT_EQ(want, std::string(buf.data()));
}

TEST_F(ReplSuffixTest, SeekAcrossLargePayload) {
    /* Seeks are HDR + (logical - base); read across a former index interval. */
    const size_t chunk = 32 * 1024;
    std::vector<char> a(chunk, 'A');
    std::vector<char> b(chunk, 'B');
    std::vector<char> c(chunk, 'C');

    long long off = 0;
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, off, a.data(), a.size()));
    off += chunk;
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, off, b.data(), b.size()));
    off += chunk;
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, off, c.data(), c.size()));

    char probe[8];
    /* Just before 64 KiB boundary (still in A/B). */
    EXPECT_EQ(4, replSuffixRead(ID_A, 64 * 1024 - 2, probe, 4));
    EXPECT_EQ('B', probe[0]);
    EXPECT_EQ('B', probe[1]);
    EXPECT_EQ('C', probe[2]);
    EXPECT_EQ('C', probe[3]);

    EXPECT_EQ(4, replSuffixRead(ID_A, 64 * 1024, probe, 4));
    EXPECT_EQ(0, memcmp(probe, "CCCC", 4));
}

TEST_F(ReplSuffixTest, UncleanRestartUnlinksFiles) {
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 10, "hello", 5));
    std::string path = pathFor(ID_A);
    ASSERT_EQ(0, access(path.c_str(), F_OK));
    replSuffixShutdown();

    /* Clean shutdown wrote the marker; remove it to simulate a crash. */
    std::string marker = std::string(tmpdir) + "/clean";
    ASSERT_EQ(0, unlink(marker.c_str()));

    replSuffixInit();
    EXPECT_FALSE(replSuffixContains(ID_A, 10));
    EXPECT_EQ(-1, replSuffixBaseOffset());
    EXPECT_NE(0, access(path.c_str(), F_OK));
}

TEST_F(ReplSuffixTest, IndexEraFileUnlinkedOnOpen) {
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 1, "xyz", 3));
    std::string path = pathFor(ID_A);
    replSuffixShutdown();

    /* Downgrade the header version to v1 (index-era) → unlink on open. */
    int fd = open(path.c_str(), O_RDWR);
    ASSERT_GE(fd, 0);
    uint32_t v1 = 1;
    ASSERT_EQ(4, pwrite(fd, &v1, 4, 4));
    close(fd);

    replSuffixInit();
    EXPECT_FALSE(replSuffixContains(ID_A, 1));
    EXPECT_NE(0, access(path.c_str(), F_OK));
}

TEST_F(ReplSuffixTest, AfterLoadDropsNonCurrent) {
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 0, "aaa", 3));
    ASSERT_EQ(C_OK, replSuffixAppend(ID_B, 0, "bbb", 3));
    EXPECT_TRUE(replSuffixContains(ID_A, 0));
    EXPECT_TRUE(replSuffixContains(ID_B, 0));
    std::string path_b = pathFor(ID_B);

    /* History now only recognizes ID_A. */
    memset(server.replid2, '0', CONFIG_RUN_ID_SIZE);
    server.replid2[CONFIG_RUN_ID_SIZE] = '\0';
    server.second_replid_offset = -1;
    replSuffixAfterLoad();

    EXPECT_TRUE(replSuffixContains(ID_A, 0));
    EXPECT_FALSE(replSuffixContains(ID_B, 0));
    EXPECT_NE(0, access(path_b.c_str(), F_OK));
}

TEST_F(ReplSuffixTest, ThirdIdReclaimsNonCurrentSlot) {
    static const char *ID_C = "cccccccccccccccccccccccccccccccccccccccc";

    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 0, "aaa", 3));
    ASSERT_EQ(C_OK, replSuffixAppend(ID_B, 0, "bbb", 3));

    memcpy(server.replid, ID_C, CONFIG_RUN_ID_SIZE + 1);
    memcpy(server.replid2, ID_A, CONFIG_RUN_ID_SIZE + 1);
    server.second_replid_offset = 1;

    ASSERT_EQ(C_OK, replSuffixAppend(ID_C, 10, "ccc", 3));
    EXPECT_EQ(0, replSuffixIsBroken());
    EXPECT_TRUE(replSuffixContains(ID_C, 10));
    EXPECT_TRUE(replSuffixContains(ID_A, 0));
    EXPECT_FALSE(replSuffixContains(ID_B, 0));
    EXPECT_NE(0, access(pathFor(ID_B).c_str(), F_OK));
}

TEST_F(ReplSuffixTest, HasRangeReflectsContains) {
    EXPECT_EQ(0, replSuffixHasRange(0));
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 100, "abcd", 4));
    EXPECT_EQ(1, replSuffixHasRange(100));
    EXPECT_EQ(1, replSuffixHasRange(103));
    EXPECT_EQ(0, replSuffixHasRange(104));
    EXPECT_EQ(0, replSuffixHasRange(99));
}

/* HasRange must see offsets that live only on the replid2 file. */
TEST_F(ReplSuffixTest, HasRangeSeesReplid2File) {
    memcpy(server.replid, ID_B, CONFIG_RUN_ID_SIZE + 1);
    memcpy(server.replid2, ID_A, CONFIG_RUN_ID_SIZE + 1);
    server.second_replid_offset = 1000;
    replSuffixShutdown();
    replSuffixInit();

    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 50, "wxyz", 4));
    EXPECT_FALSE(replSuffixContains(ID_B, 50));
    EXPECT_TRUE(replSuffixContains(ID_A, 50));
    EXPECT_EQ(1, replSuffixHasRange(50));
    EXPECT_EQ(0, replSuffixHasRange(54));
}

/* replid2 offers must respect second_replid_offset like PSYNC history. */
TEST_F(ReplSuffixTest, HasRangeRespectsSecondReplidOffset) {
    memcpy(server.replid, ID_B, CONFIG_RUN_ID_SIZE + 1);
    memcpy(server.replid2, ID_A, CONFIG_RUN_ID_SIZE + 1);
    server.second_replid_offset = 100;
    replSuffixShutdown();
    replSuffixInit();

    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 90, "0123456789", 10)); /* 90..99 */
    EXPECT_EQ(1, replSuffixHasRange(99));
    EXPECT_EQ(0, replSuffixHasRange(100)); /* not in file */
    /* Past the history handoff even if the file still holds bytes. */
    server.second_replid_offset = 95;
    EXPECT_EQ(1, replSuffixHasRange(95));
    EXPECT_EQ(0, replSuffixHasRange(96));
    char buf[4];
    EXPECT_EQ(-1, replSuffixRead(ID_A, 96, buf, 1));
}

/* Gap advances the suffix base: holds below it must be dropped. */
TEST_F(ReplSuffixTest, GapNotifiesHoldsBaseMoved) {
    list *saved = server.catchup_holds;
    server.catchup_holds = listCreate();
    listSetFreeMethod(server.catchup_holds, zfree);
    replHoldAdd("r:1", ID_A, 10); /* needs 11 → dropped when base moves to 100 */
    replHoldAdd("r:2", ID_A, 99); /* needs 100 → kept (not strictly below base) */

    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 0, "abcd", 4));
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 100, "zzzz", 4)); /* gap → base 100 */

    EXPECT_EQ(1UL, listLength(server.catchup_holds));
    EXPECT_EQ(100, replHoldsMinOffset());

    listRelease(server.catchup_holds);
    server.catchup_holds = saved;
}

/* Disable must drop files so re-enable cannot HasRange a skipped range. */
TEST_F(ReplSuffixTest, DisableDropsFiles) {
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 0, "abcd", 4));
    std::string path = pathFor(ID_A);
    EXPECT_EQ(0, access(path.c_str(), F_OK));

    server.repl_suffix_max_bytes = 0;
    replSuffixApplyMaxBytes();

    EXPECT_NE(0, access(path.c_str(), F_OK));
    EXPECT_FALSE(replSuffixContains(ID_A, 0));
    EXPECT_EQ(0, replSuffixHasRange(0));
}

TEST_F(ReplSuffixTest, CapCountsBothFiles) {
    server.repl_suffix_max_bytes = 20;
    replSuffixShutdown();
    replSuffixInit();
    replSuffixSpillSetSyncForTest(1);

    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 0, "0123456789", 10));
    ASSERT_EQ(C_OK, replSuffixAppend(ID_B, 100, "ABCDEFGHIJ", 10));
    /* Total 20 at cap. EvictOldest with need 0 while at cap → no move. */
    EXPECT_EQ(-1, replSuffixEvictOldest(0));

    /* Shrink cap below total: oldest file (ID_A at base 0) loses prefix. */
    server.repl_suffix_max_bytes = 12;
    long long new_base = replSuffixEvictOldest(0);
    EXPECT_EQ(8, new_base);
    EXPECT_EQ(2, replSuffixLength()); /* primary ID_A kept 2 */
    EXPECT_FALSE(replSuffixContains(ID_A, 0));
    EXPECT_TRUE(replSuffixContains(ID_A, 8));
    EXPECT_TRUE(replSuffixContains(ID_B, 100));
    EXPECT_TRUE(replSuffixContains(ID_B, 109));
}

TEST_F(ReplSuffixTest, CapEvictOldestPrefix) {
    server.repl_suffix_max_bytes = 100;
    replSuffixShutdown();
    replSuffixInit();

    const char *all = "0123456789abcdefghijKLMNOPQRST";
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 0, all, 10));
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 10, all + 10, 10));
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 20, all + 20, 10));
    EXPECT_EQ(30, replSuffixLength());

    /* Shrink visible history by needing free space under a tiny cap.
     * over = 30 - 12 = 18 → new_base 18, keep "ijKLMNOPQRST". */
    server.repl_suffix_max_bytes = 12;
    long long new_base = replSuffixEvictOldest(0);
    EXPECT_EQ(18, new_base);
    EXPECT_EQ(12, replSuffixLength());
    EXPECT_EQ(new_base, replSuffixBaseOffset());
    EXPECT_FALSE(replSuffixContains(ID_A, 0));
    EXPECT_TRUE(replSuffixContains(ID_A, new_base));

    char buf[16];
    memset(buf, 0, sizeof(buf));
    EXPECT_EQ(12, replSuffixRead(ID_A, new_base, buf, sizeof(buf) - 1));
    EXPECT_STREQ("ijKLMNOPQRST", buf);
    EXPECT_EQ(0, memcmp(buf, all + new_base, 12));
}

TEST_F(ReplSuffixTest, PinBlocksEvictionPastFloor) {
    server.repl_suffix_max_bytes = 20;
    replSuffixShutdown();
    replSuffixInit();

    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 0, "0123456789abcdefghij", 20));
    replSuffixPinMin(5);

    server.repl_suffix_max_bytes = 5;
    long long new_base = replSuffixEvictOldest(0);
    EXPECT_EQ(5, new_base);
    EXPECT_EQ(5, replSuffixBaseOffset());
    EXPECT_EQ(15, replSuffixLength());

    /* Still over cap while pinned; unpin schedules Cap immediately. */
    replSuffixUnpin(5);
    EXPECT_LE(replSuffixLength(), 5);
    EXPECT_GE(replSuffixBaseOffset(), 15);
}

/* PinAdvance only moves the floor; Cap runs on ApplyMaxBytes / Unpin / Append. */
TEST_F(ReplSuffixTest, AdvancingPinAllowsFurtherEviction) {
    server.repl_suffix_max_bytes = 20;
    replSuffixShutdown();
    replSuffixInit();

    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 0, "0123456789abcdefghij", 20));
    replSuffixPinMin(0);
    server.repl_suffix_max_bytes = 5;
    EXPECT_EQ(-1, replSuffixEvictOldest(0)); /* blocked by pin at 0 */

    replSuffixPinAdvance(0, 10);
    EXPECT_EQ(0, replSuffixBaseOffset()); /* Cap not on advance */
    EXPECT_EQ(10, replSuffixPinMinOffset());

    replSuffixApplyMaxBytes(); /* Cap up to the new floor */
    EXPECT_EQ(10, replSuffixBaseOffset());
    EXPECT_EQ(10, replSuffixLength());

    char buf[4];
    EXPECT_EQ(4, replSuffixRead(ID_A, 10, buf, 4));

    replSuffixUnpin(10);
    EXPECT_LE(replSuffixLength(), 5);
}

/* PinAdvance keeps a continuous floor; Cap later must not pass the new pin. */
TEST_F(ReplSuffixTest, PinAdvanceKeepsCursorUnderOverCap) {
    server.repl_suffix_max_bytes = 20;
    replSuffixShutdown();
    replSuffixInit();

    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 0, "0123456789abcdefghij", 20));
    replSuffixPinMin(0);
    server.repl_suffix_max_bytes = 5;
    replSuffixApplyMaxBytes();
    EXPECT_EQ(20, replSuffixLength()); /* still pinned at 0 */

    replSuffixPinAdvance(0, 4);
    EXPECT_EQ(0, replSuffixBaseOffset()); /* no rewrite on advance */
    EXPECT_EQ(4, replSuffixPinMinOffset());

    replSuffixApplyMaxBytes();
    EXPECT_EQ(4, replSuffixBaseOffset());
    EXPECT_EQ(16, replSuffixLength());

    char buf[4];
    EXPECT_EQ(4, replSuffixRead(ID_A, 4, buf, 4));
    EXPECT_EQ(0, memcmp(buf, "4567", 4));

    replSuffixUnpin(4);
    EXPECT_LE(replSuffixLength(), 5);
}

/* Shrink blocked by a pin must reclaim as soon as that pin is released. */
TEST_F(ReplSuffixTest, UnpinEnforcesCapAfterBlockedShrink) {
    server.repl_suffix_max_bytes = 20;
    replSuffixShutdown();
    replSuffixInit();

    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 0, "0123456789abcdefghij", 20));
    replSuffixPinMin(10);
    server.repl_suffix_max_bytes = 5;
    replSuffixApplyMaxBytes();
    EXPECT_EQ(10, replSuffixLength()); /* at the pin, still over the new cap */

    replSuffixUnpin(10);
    EXPECT_LE(replSuffixLength(), 5);
}

/* Cap rewrite would drop pending tail; defer while a Serve pin is active. */
TEST_F(ReplSuffixTest, CapDefersRewriteWhilePinnedPending) {
    server.repl_suffix_max_bytes = 40;
    replSuffixShutdown();
    replSuffixInit();

    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 0, "0123456789abcdefghij", 20));
    replSuffixPinMin(10);
    replSuffixSpillSetSyncForTest(0);
    replSuffixSpillSetDeferBioForTest(1);
    ASSERT_EQ(C_OK, replSuffixSpill(ID_A, 20, "wxyz", 4));

    server.repl_suffix_max_bytes = 5;
    EXPECT_EQ(-1, replSuffixEvictOldest(0)); /* pin + pending: no rewrite */

    replSuffixSpillCompleteDeferredForTest();
    replSuffixSpillPoll();
    EXPECT_EQ(10, replSuffixEvictOldest(0)); /* pending gone: reclaim to pin */
    EXPECT_EQ(10, replSuffixBaseOffset());

    replSuffixUnpin(10);
    EXPECT_LE(replSuffixLength(), 5);
    replSuffixSpillSetDeferBioForTest(0);
    replSuffixSpillSetSyncForTest(1);
}

/* Cap floor is pins only: a soft hold must not block reclaim past its offset. */
TEST_F(ReplSuffixTest, CapReclaimsPastHoldWithoutPin) {
    list *saved = server.catchup_holds;
    server.catchup_holds = listCreate();
    listSetFreeMethod(server.catchup_holds, zfree);

    server.repl_suffix_max_bytes = 20;
    replSuffixShutdown();
    replSuffixInit();

    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 0, "0123456789abcdefghij", 20));
    replHoldAdd("r:cap", ID_A, 5); /* needs 6; Cap may delete this hold */
    EXPECT_EQ(6, replHoldsMinOffset());

    server.repl_suffix_max_bytes = 5;
    replSuffixApplyMaxBytes();
    EXPECT_LE(replSuffixLength(), 5);
    EXPECT_EQ(-1, replHoldsMinOffset()); /* SuffixBaseMoved dropped the hold */

    listRelease(server.catchup_holds);
    server.catchup_holds = saved;
}

TEST_F(ReplSuffixTest, DropClearsFiles) {
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 7, "data", 4));
    std::string path = pathFor(ID_A);
    EXPECT_EQ(0, access(path.c_str(), F_OK));
    replSuffixDrop();
    EXPECT_NE(0, access(path.c_str(), F_OK));
    EXPECT_FALSE(replSuffixContains(ID_A, 7));
    EXPECT_EQ(0, replSuffixIsBroken());
}

TEST_F(ReplSuffixTest, EmptyBaseReassignPersistsOnDisk) {
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 100, "ab", 2));
    /* Need more free space than available → drop the whole payload. */
    long long emptied_at = replSuffixEvictOldest(server.repl_suffix_max_bytes);
    ASSERT_EQ(102, emptied_at);
    EXPECT_EQ(0, replSuffixLength());
    EXPECT_EQ(102, replSuffixBaseOffset());

    /* Empty file adopts a new base; header must match across reopen. */
    ASSERT_EQ(C_OK, replSuffixAppend(ID_A, 500, "Z", 1));
    EXPECT_EQ(500, replSuffixBaseOffset());
    EXPECT_EQ(1, replSuffixLength());

    replSuffixShutdown();
    replSuffixInit();
    EXPECT_EQ(500, replSuffixBaseOffset());
    EXPECT_TRUE(replSuffixContains(ID_A, 500));
    char buf[4] = {0};
    EXPECT_EQ(1, replSuffixRead(ID_A, 500, buf, 1));
    EXPECT_EQ('Z', buf[0]);
}
