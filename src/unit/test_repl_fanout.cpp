/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "generated_wrappers.hpp"

#include <cstdio>
#include <functional>
#include <map>
#include <set>
#include <string>

extern "C" {
#include "repl_fanout.h"
#include "server.h"
}

static const long long MiB = 1024 * 1024;

TEST(CatchupBucketTest, ZeroRateIsUnlimited) {
    catchupBucket b = {};
    EXPECT_EQ(catchupBucketTake(&b, 0, 500 * MiB, 1, 0), 500 * MiB);
    EXPECT_EQ(catchupBucketTake(&b, 0, 500 * MiB, 1, 0), 500 * MiB);
}

TEST(CatchupBucketTest, FreshBucketAllowsOneSecondBurst) {
    catchupBucket b = {};
    EXPECT_EQ(catchupBucketTake(&b, 10 * MiB, 64 * MiB, 1, 5000000), 10 * MiB);
    EXPECT_EQ(catchupBucketTake(&b, 10 * MiB, 64 * MiB, 1, 5000000), 0);
}

TEST(CatchupBucketTest, RefillsByElapsedTime) {
    catchupBucket b = {};
    catchupBucketTake(&b, 10 * MiB, 10 * MiB, 1, 1000000);
    /* 250 ms at 10 MiB/s is 2.5 MiB. */
    EXPECT_EQ(catchupBucketTake(&b, 10 * MiB, 64 * MiB, 1, 1250000), 10 * MiB / 4);
}

TEST(CatchupBucketTest, SmallAsksLeaveTheRest) {
    catchupBucket b = {};
    EXPECT_EQ(catchupBucketTake(&b, 10 * MiB, 4 * MiB, 1, 1000000), 4 * MiB);
    EXPECT_EQ(catchupBucketTake(&b, 10 * MiB, 64 * MiB, 1, 1000000), 6 * MiB);
}

TEST(CatchupBucketTest, LongIdleDoesNotOverfill) {
    catchupBucket b = {};
    catchupBucketTake(&b, 10 * MiB, 10 * MiB, 1, 1000000);
    EXPECT_EQ(catchupBucketTake(&b, 10 * MiB, 1000 * MiB, 1, 3600LL * 1000000), 10 * MiB);
}

TEST(CatchupBucketTest, ClockGoingBackGivesNothingNew) {
    catchupBucket b = {};
    catchupBucketTake(&b, 10 * MiB, 10 * MiB, 1, 2000000);
    EXPECT_EQ(catchupBucketTake(&b, 10 * MiB, 64 * MiB, 1, 1000000), 0);
}

TEST(CatchupBucketTest, LoweringRateClampsSavedTokens) {
    catchupBucket b = {};
    catchupBucketTake(&b, 100 * MiB, 0, 1, 1000000);
    EXPECT_EQ(catchupBucketTake(&b, 1 * MiB, 64 * MiB, 1, 1000000), 1 * MiB);
}

TEST(CatchupBucketTest, KeepsFractionsOfAByte) {
    /* 1 MiB/s is 1.048576 bytes per microsecond; one step per microsecond must still add up to 1 MiB. */
    catchupBucket b = {};
    catchupBucketTake(&b, MiB, MiB, 1, 1000000);
    long long got = 0;
    for (long long t = 1000001; t <= 2000000; t++) got += catchupBucketTake(&b, MiB, MiB, 1, t);
    EXPECT_GE(got, MiB - 1);
    EXPECT_LE(got, MiB);
}

TEST(CatchupBucketTest, ChargesEveryCopyAndKeepsWhatItCannotSplit) {
    catchupBucket b = {};
    catchupBucketTake(&b, MiB, MiB, 1, 1000000);
    long long per_copy = 0;
    for (long long t = 1000001; t <= 2000000; t++) per_copy += catchupBucketTake(&b, MiB, 16384, 64, t);
    EXPECT_GE(per_copy * 64, MiB - 64);
    EXPECT_LE(per_copy * 64, MiB);
}

TEST(CatchupBucketTest, TopRateDoesNotOverflow) {
    const long long top = 1000000LL * MiB;
    catchupBucket b = {};
    EXPECT_EQ(catchupBucketTake(&b, top, 2 * top, 1, 3600LL * 1000000), top);
    EXPECT_EQ(catchupBucketTake(&b, top, 2 * top, 1, 3600LL * 1000000 + 1), top / 1000000);
    EXPECT_EQ(catchupBucketTake(&b, top, 2 * top, 1, 7200LL * 1000000), top);
}

static std::string nm(uint64_t id) {
    return "10.0.0.1:" + std::to_string(6000 + id);
}

static const char *ID_A = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
static const char *ID_B = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

struct FakeReplica {
    long long pending = 0;
    long long received = 0; /* gap bytes, keepalive newlines not included */
    long long newlines = 0;
    bool accepted = false;
    long long done_at = -1;
    std::string done_name;
    bool gone = false;
    bool dropped = false;
    bool drains = true; /* a fast replica empties its buffer between steps */
};

static std::map<uint64_t, FakeReplica> replicas;
static long long suffix_end;    /* read returns 0 at this offset */
static long long backlog_start; /* -1 = where the suffix ends */
static long long read_calls;
static long long read_bytes;
static bool read_fails;
static long long allow_left; /* bytes the cap still grants, -1 = unlimited */
static long long spilled_to; /* read answers CATCHUP_READ_WAIT from this offset on, -1 = never */
static std::multiset<long long> pins;
static int away; /* replicas still disconnected that could ask for a group's offset */
static std::string awaited_for;

static long long fakeRead(const char *, long long off, char *buf, long long len) {
    read_calls++;
    if (read_fails) return -1;
    if (spilled_to >= 0 && off >= spilled_to) return CATCHUP_READ_WAIT;
    if (spilled_to >= 0 && spilled_to - off < len) len = spilled_to - off;
    long long n = suffix_end - off < len ? suffix_end - off : len;
    memset(buf, 'x', n);
    read_bytes += n;
    return n;
}
static void fakeDone(uint64_t id, const char *name, long long off) {
    replicas[id].done_at = off;
    replicas[id].done_name = name;
}
static int fakeWrite(uint64_t id, const char *buf, long long len) {
    FakeReplica &r = replicas[id];
    if (r.gone) return -1;
    r.pending += len;
    if (len == 1 && buf[0] == '\n')
        r.newlines++;
    else
        r.received += len;
    return 0;
}
static int fakeAccept(uint64_t id) {
    FakeReplica &r = replicas[id];
    if (r.gone) return -1;
    r.accepted = true;
    return 0;
}
static long long fakePending(uint64_t id) {
    return replicas[id].gone ? -1 : replicas[id].pending;
}
static void fakeDrop(uint64_t id) {
    replicas[id].dropped = true;
}
static long long fakeBacklogStart() {
    return backlog_start < 0 ? suffix_end : backlog_start;
}
static int fakeAwaited(long long, const char *name) {
    awaited_for = name;
    return away;
}
static void fakePin(long long from, long long to) {
    if (from >= 0) pins.erase(pins.find(from));
    if (to >= 0) pins.insert(to);
}
static long long fakeAllow(long long want, int copies, long long) {
    if (allow_left < 0) return want;
    long long got = want < allow_left / copies ? want : allow_left / copies;
    allow_left -= got * copies;
    return got;
}

class CatchupFanoutTest : public ::testing::Test {
  protected:
    catchupFanoutOps saved;
    int saved_delay;
    int saved_timeout;

    void SetUp() override {
        static char to_stdout[] = "";
        if (!server.logfile) server.logfile = to_stdout;
        saved = catchupOps;
        saved_delay = server.repl_catchup_delay_ms;
        saved_timeout = server.repl_timeout;
        server.repl_timeout = 60;
        catchupOps = {fakeRead, fakeAccept, fakeDone, fakeWrite, fakePending,
                      fakeDrop, fakeAllow, fakeBacklogStart, fakePin, fakeAwaited};
        catchupFanoutReset();
        pins.clear();
        spilled_to = -1;
        away = 1;
        replicas.clear();
        suffix_end = 0;
        backlog_start = -1;
        read_calls = 0;
        read_bytes = 0;
        read_fails = false;
        allow_left = -1;
        server.repl_catchup_delay_ms = 1000;
    }

    void TearDown() override {
        catchupFanoutReset();
        catchupOps = saved;
        server.repl_catchup_delay_ms = saved_delay;
        server.repl_timeout = saved_timeout;
    }

    /* Steps until no group is left, draining fast replicas between steps like the event loop would. */
    void runToEnd(long long now_us) {
        for (int i = 0; i < 100000 && catchupFanoutGroupCount(); i++) {
            catchupFanoutStep(now_us);
            for (auto &kv : replicas)
                if (kv.second.drains) kv.second.pending = 0;
        }
    }
};

TEST_F(CatchupFanoutTest, NoReaderMeansNoDiskPath) {
    catchupOps.read = nullptr;
    EXPECT_EQ(catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0), C_ERR);
    EXPECT_EQ(catchupFanoutGroupCount(), 0u);
}

TEST_F(CatchupFanoutTest, ThreeReplicasSameGapReadTheDiskOnce) {
    suffix_end = 100 + 5 * 1024 * 1024;
    for (uint64_t id = 1; id <= 3; id++) ASSERT_EQ(catchupFanoutJoin(id, nm(id).c_str(), ID_A, 100, id * 1000), C_OK);
    runToEnd(2000000);
    EXPECT_EQ(catchupStats.disk_bytes_read, 5 * 1024 * 1024);
    EXPECT_EQ(catchupStats.bytes_sent, 15 * 1024 * 1024);
    EXPECT_EQ(catchupStats.groups, 1);
    EXPECT_EQ(catchupStats.waiters_coalesced, 2);
    for (uint64_t id = 1; id <= 3; id++) {
        EXPECT_EQ(replicas[id].received, 5 * 1024 * 1024);
        EXPECT_EQ(replicas[id].done_at, suffix_end);
    }
}

TEST_F(CatchupFanoutTest, NothingIsSentBeforeTheDelay) {
    suffix_end = 200;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutStep(999999);
    EXPECT_EQ(read_calls, 0);
    catchupFanoutStep(1000000);
    EXPECT_GT(read_calls, 0);
}

TEST_F(CatchupFanoutTest, ZeroDelayStartsOnTheNextStep) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 200;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutStep(0);
    EXPECT_EQ(replicas[1].received, 100);
}

TEST_F(CatchupFanoutTest, DifferentStartOrReplidGetsItsOwnRead) {
    suffix_end = 10000;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 200, 0);
    catchupFanoutJoin(3, nm(3).c_str(), ID_B, 100, 0);
    runToEnd(1000000);
    EXPECT_EQ(catchupStats.groups, 3);
    EXPECT_EQ(catchupStats.waiters_coalesced, 0);
    EXPECT_EQ(catchupStats.disk_bytes_read, 9900 + 9800 + 9900);
}

TEST_F(CatchupFanoutTest, LateArrivalAfterSendStartsGetsANewGroup) {
    suffix_end = 100 + 4 * 1024 * 1024;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutStep(1000000);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 100, 1000000);
    runToEnd(3000000);
    EXPECT_EQ(catchupStats.groups, 2);
    EXPECT_EQ(replicas[2].received, 4 * 1024 * 1024);
}

TEST_F(CatchupFanoutTest, SlowReplicaIsDroppedAloneAndTheOthersFinish) {
    suffix_end = 100 + 80 * 1024 * 1024;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 100, 0);
    replicas[2].drains = false;
    runToEnd(1000000);
    EXPECT_TRUE(replicas[2].dropped);
    EXPECT_FALSE(replicas[1].dropped);
    EXPECT_EQ(replicas[1].done_at, suffix_end);
    EXPECT_EQ(replicas[2].done_at, -1);
    EXPECT_EQ(catchupStats.fallbacks, 1);
    EXPECT_EQ(catchupStats.disk_bytes_read, 80 * 1024 * 1024);
}

TEST_F(CatchupFanoutTest, DroppedReplicaGoesFullOnItsNextTry) {
    suffix_end = 100 + 80 * 1024 * 1024;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 100, 0);
    replicas[2].drains = false;
    runToEnd(1000000);
    ASSERT_TRUE(replicas[2].dropped);
    /* Same replica reconnects under a new client id. */
    EXPECT_EQ(catchupFanoutJoin(7, nm(2).c_str(), ID_A, 100, 2000000), C_ERR);
    EXPECT_EQ(catchupFanoutGroupCount(), 0u);
    EXPECT_EQ(replicas[7].received, 0);
    EXPECT_EQ(catchupFanoutJoin(8, nm(2).c_str(), ID_A, 100, 3000000), C_OK);
    EXPECT_EQ(catchupFanoutJoin(9, nm(1).c_str(), ID_A, 100, 3000000), C_OK);
}

TEST_F(CatchupFanoutTest, ReadErrorSendsEveryWaiterFullOnRetry) {
    suffix_end = 10000;
    read_fails = true;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 100, 0);
    catchupFanoutStep(1000000);
    read_fails = false;
    EXPECT_EQ(catchupFanoutJoin(3, nm(1).c_str(), ID_A, 100, 2000000), C_ERR);
    EXPECT_EQ(catchupFanoutJoin(4, nm(2).c_str(), ID_A, 100, 2000000), C_ERR);
}

TEST_F(CatchupFanoutTest, AFullSyncTakenAnotherWayClearsTheDroppedMark) {
    suffix_end = 10000;
    read_fails = true;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutStep(1000000);
    read_fails = false;
    /* Its next PSYNC went full without asking for disk, so a later catch-up is a new one. */
    catchupFanoutForgetDropped(nm(1).c_str());
    EXPECT_EQ(catchupFanoutJoin(2, nm(1).c_str(), ID_A, 100, 2000000), C_OK);
}

TEST_F(CatchupFanoutTest, GoneClientIsNotSentFull) {
    suffix_end = 100 + 1024 * 1024;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    replicas[1].gone = true;
    runToEnd(1000000);
    EXPECT_EQ(catchupFanoutJoin(2, nm(1).c_str(), ID_A, 100, 2000000), C_OK);
}

TEST_F(CatchupFanoutTest, ALoneSlowReplicaIsNotDropped) {
    /* With nobody faster, slow is just the link speed; the group waits for it. */
    suffix_end = 100 + 2 * 1024 * 1024;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    replicas[1].drains = false;
    for (int i = 0; i < 50; i++) catchupFanoutStep(1000000);
    EXPECT_FALSE(replicas[1].dropped);
    EXPECT_LE(replicas[1].pending, CATCHUP_HIGH_WATER + CATCHUP_CHUNK);
    replicas[1].drains = true;
    runToEnd(1000000);
    EXPECT_EQ(replicas[1].done_at, suffix_end);
}

TEST_F(CatchupFanoutTest, HandoffWaitsUntilTheGapHasLeftTheOutputBuffer) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 4096;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    replicas[1].drains = false;
    catchupFanoutStep(1);
    EXPECT_EQ(replicas[1].received, 4096);
    EXPECT_EQ(replicas[1].done_at, -1);
    EXPECT_EQ(catchupFanoutGroupCount(), 1u);
    replicas[1].pending = 0;
    catchupFanoutStep(2);
    EXPECT_EQ(replicas[1].done_at, suffix_end);
    EXPECT_EQ(catchupFanoutGroupCount(), 0u);
}

TEST_F(CatchupFanoutTest, GoneClientIsForgottenWithoutAFallback) {
    suffix_end = 100 + 1024 * 1024;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 100, 0);
    replicas[2].gone = true;
    runToEnd(1000000);
    EXPECT_EQ(replicas[1].done_at, suffix_end);
    EXPECT_FALSE(replicas[2].dropped);
    EXPECT_EQ(catchupStats.fallbacks, 0);
}

TEST_F(CatchupFanoutTest, ReadErrorDropsTheWholeGroup) {
    suffix_end = 10000;
    read_fails = true;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 100, 0);
    catchupFanoutStep(1000000);
    EXPECT_TRUE(replicas[1].dropped);
    EXPECT_TRUE(replicas[2].dropped);
    EXPECT_EQ(catchupStats.fallbacks, 2);
    EXPECT_EQ(catchupFanoutGroupCount(), 0u);
}

/* The suffix ends at 1100 and the backlog starts at 5000, so bytes 1100 to 4999 are nowhere. */
TEST_F(CatchupFanoutTest, AReadOfZeroShortOfTheBacklogStartIsAReadError) {
    suffix_end = 1100;
    backlog_start = 5000;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    runToEnd(2000000);
    EXPECT_EQ(replicas[1].done_at, -1);
    EXPECT_TRUE(replicas[1].dropped);
    EXPECT_EQ(catchupStats.fallbacks, 1);
    EXPECT_EQ(catchupFanoutJoin(2, nm(1).c_str(), ID_A, 100, 3000000), C_ERR);
}

TEST_F(CatchupFanoutTest, AReadOfZeroPastTheBacklogStartHandsOff) {
    suffix_end = 1100;
    backlog_start = 600;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    runToEnd(2000000);
    EXPECT_EQ(replicas[1].received, 1000);
    EXPECT_EQ(replicas[1].done_at, 1100);
    EXPECT_FALSE(replicas[1].dropped);
    EXPECT_EQ(catchupStats.fallbacks, 0);
}

TEST_F(CatchupFanoutTest, BandwidthCapLimitsBytesPerStep) {
    suffix_end = 100 + 1024 * 1024;
    allow_left = 40000;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 100, 0);
    catchupFanoutStep(1000000);
    /* The cap counts every byte sent, so two replicas share it. */
    EXPECT_EQ(catchupStats.bytes_sent, 40000);
    EXPECT_EQ(catchupStats.disk_bytes_read, read_bytes);
    EXPECT_EQ(replicas[1].received, 20000);
    EXPECT_EQ(replicas[2].received, 20000);
}

TEST_F(CatchupFanoutTest, BandwidthCapNeverOvershootsWithUnevenSplit) {
    suffix_end = 100 + 1024 * 1024;
    allow_left = 40000;
    for (uint64_t id = 1; id <= 3; id++) catchupFanoutJoin(id, nm(id).c_str(), ID_A, 100, 0);
    catchupFanoutStep(1000000);
    EXPECT_LE(catchupStats.bytes_sent, 40000);
    EXPECT_EQ(replicas[1].received, replicas[2].received);
    EXPECT_EQ(replicas[1].received, replicas[3].received);
    EXPECT_GT(catchupStats.bytes_sent, 40000 - 3);
}

TEST_F(CatchupFanoutTest, BandwidthCapReadsEachSuffixByteOnce) {
    suffix_end = 100 + 1024 * 1024;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 100, 0);
    for (int i = 0; i < 100000 && catchupFanoutGroupCount(); i++) {
        allow_left = 10000;
        catchupFanoutStep(1000000);
        for (auto &kv : replicas) kv.second.pending = 0;
    }
    EXPECT_EQ(read_bytes, 1024 * 1024);
    EXPECT_EQ(catchupStats.disk_bytes_read, 1024 * 1024);
    EXPECT_EQ(replicas[1].received, 1024 * 1024);
    EXPECT_EQ(replicas[2].received, 1024 * 1024);
}


TEST_F(CatchupFanoutTest, DropAllClosesEveryWaiterAsAFallback) {
    suffix_end = 100 + 4 * 1024 * 1024;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 200, 0);
    catchupFanoutStep(1000000);
    catchupFanoutJoin(3, nm(3).c_str(), ID_A, 100, 1000000);
    catchupFanoutDropAll(0);
    for (uint64_t id = 1; id <= 3; id++) {
        EXPECT_TRUE(replicas[id].dropped);
        EXPECT_EQ(replicas[id].done_at, -1);
    }
    EXPECT_EQ(catchupStats.fallbacks, 3);
    EXPECT_EQ(catchupFanoutGroupCount(), 0u);
    runToEnd(2000000);
    for (uint64_t id = 1; id <= 3; id++) EXPECT_EQ(replicas[id].done_at, -1);
}


TEST_F(CatchupFanoutTest, DropAllForgetsDroppedNamesFromTheOldHistory) {
    suffix_end = 100 + 80 * 1024 * 1024;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 100, 0);
    replicas[2].drains = false;
    runToEnd(1000000);
    ASSERT_TRUE(replicas[2].dropped);
    catchupFanoutDropAll(0);
    EXPECT_EQ(catchupFanoutJoin(7, nm(2).c_str(), ID_B, 100, 2000000), C_OK);
}

TEST_F(CatchupFanoutTest, TwoGroupsShareTheCap) {
    suffix_end = 100 + 8 * 1024 * 1024;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 5000, 0);
    for (int i = 0; i < 100; i++) {
        allow_left = 10000;
        catchupFanoutStep(1000000);
        for (auto &kv : replicas) kv.second.pending = 0;
    }
    EXPECT_EQ(replicas[1].received + replicas[2].received, 100 * 10000);
    EXPECT_GE(replicas[2].received, 100 * 10000 * 4 / 10);
    EXPECT_GE(replicas[1].received, 100 * 10000 * 4 / 10);
}

TEST_F(CatchupFanoutTest, HasWaiterUntilTheHandoff) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 4096;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    EXPECT_TRUE(catchupFanoutHasWaiter(1));
    EXPECT_FALSE(catchupFanoutHasWaiter(2));
    runToEnd(1);
    EXPECT_EQ(replicas[1].done_at, suffix_end);
    EXPECT_FALSE(catchupFanoutHasWaiter(1));
}

TEST_F(CatchupFanoutTest, ContinueIsSentOnlyWhenTheGroupStarts) {
    suffix_end = 200;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 100, 500000);
    catchupFanoutStep(999999);
    EXPECT_FALSE(replicas[1].accepted);
    EXPECT_FALSE(replicas[2].accepted);
    catchupFanoutStep(1000000);
    EXPECT_TRUE(replicas[1].accepted);
    EXPECT_TRUE(replicas[2].accepted);
}

TEST_F(CatchupFanoutTest, WaitingReplicasGetANewlineEverySecond) {
    server.repl_catchup_delay_ms = 8000;
    suffix_end = 200;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    for (long long t = 0; t < 8000000; t += 100000) catchupFanoutStep(t);
    EXPECT_EQ(replicas[1].newlines, 7);
    EXPECT_EQ(replicas[1].received, 0);
    EXPECT_FALSE(replicas[1].accepted);
    EXPECT_EQ(catchupStats.bytes_sent, 0);
}

TEST_F(CatchupFanoutTest, LongDelayIsKeptWhateverTheReplTimeout) {
    server.repl_timeout = 4;
    server.repl_catchup_delay_ms = 8000;
    suffix_end = 200;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutStep(7999999);
    EXPECT_EQ(read_calls, 0);
    catchupFanoutStep(8000000);
    EXPECT_GT(read_calls, 0);
}

TEST_F(CatchupFanoutTest, AGroupWhoseWaitersAllLeaveDuringTheWaitIsGone) {
    server.repl_catchup_delay_ms = 8000;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    replicas[1].gone = true;
    catchupFanoutStep(1000000);
    EXPECT_EQ(catchupFanoutGroupCount(), 0u);
    EXPECT_EQ(catchupStats.fallbacks, 0);
}

TEST_F(CatchupFanoutTest, SmallGrantsAreNotLostToTheSplit) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 1024 * 1024;
    for (uint64_t id = 1; id <= 3; id++) catchupFanoutJoin(id, nm(id).c_str(), ID_A, 100, 0);
    allow_left = 0;
    for (int i = 0; i < 300; i++) {
        allow_left += 2;
        catchupFanoutStep(i);
        for (auto &kv : replicas) kv.second.pending = 0;
    }
    EXPECT_GE(catchupStats.bytes_sent, 600 - 3);
}

TEST_F(CatchupFanoutTest, LoweringTheDelayReleasesAWaitingGroup) {
    server.repl_catchup_delay_ms = 60000;
    suffix_end = 200;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutStep(1000000);
    EXPECT_EQ(read_calls, 0);
    server.repl_catchup_delay_ms = 0;
    catchupFanoutStep(2000000);
    EXPECT_GT(read_calls, 0);
}

/* The replica disconnects after the whole gap is written but before its buffer drains. */
TEST_F(CatchupFanoutTest, WaiterThatLeavesWhileItsBufferDrainsIsForgotten) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 4096;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    replicas[1].drains = false;
    catchupFanoutStep(1);
    ASSERT_EQ(replicas[1].received, 4096);
    replicas[1].gone = true;
    catchupFanoutStep(2);
    EXPECT_EQ(replicas[1].done_at, -1);
    EXPECT_EQ(catchupFanoutGroupCount(), 0u);
    EXPECT_EQ(catchupStats.fallbacks, 0);
    EXPECT_EQ(catchupFanoutJoin(2, nm(1).c_str(), ID_A, 100, 3), C_OK);
}

/* Steps every 100 ms for up to a minute: each step the cap grants sent_per_step bytes, and before every other
 * step the primary writes 2 * written_per_step more, since the backlog does not trim on every pass of the event
 * loop. Returns the time the group ended, or -1 if it never did. */
static long long runWithWrites(long long sent_per_step, long long written_per_step) {
    for (long long t = 0; t < 60000000; t += 100000) {
        allow_left = sent_per_step;
        if (t % 200000 == 0) suffix_end += 2 * written_per_step;
        catchupFanoutStep(t);
        for (auto &kv : replicas) kv.second.pending = 0;
        if (!catchupFanoutGroupCount()) return t;
    }
    return -1;
}

TEST_F(CatchupFanoutTest, ACapBelowTheWriteRateEndsInAFullSync) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 1024 * 1024;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    long long ended = runWithWrites(10000, 20000);
    ASSERT_GE(ended, 0);
    EXPECT_LE(ended, CATCHUP_STALL_US + 1000000);
    EXPECT_TRUE(replicas[1].dropped);
    EXPECT_EQ(replicas[1].done_at, -1);
    EXPECT_EQ(catchupStats.stalls, 1);
    EXPECT_EQ(catchupStats.fallbacks, 1);
    EXPECT_EQ(catchupFanoutJoin(2, nm(1).c_str(), ID_A, 100, ended), C_ERR);
}

TEST_F(CatchupFanoutTest, ACapAboveTheWriteRateFinishes) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 1024 * 1024;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    ASSERT_GE(runWithWrites(20000, 10000), 0);
    EXPECT_EQ(replicas[1].done_at, suffix_end);
    EXPECT_FALSE(replicas[1].dropped);
    EXPECT_EQ(catchupStats.stalls, 0);
}

/* A write burst that outpaces the cap for less than CATCHUP_STALL_US is waited out. */
TEST_F(CatchupFanoutTest, AShortBurstAboveTheCapIsWaitedOut) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 100000;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    long long t = 0;
    for (; t < CATCHUP_STALL_US / 2; t += 100000) {
        allow_left = 10000;
        suffix_end += 20000;
        catchupFanoutStep(t);
        replicas[1].pending = 0;
    }
    for (; t < 60000000 && catchupFanoutGroupCount(); t += 100000) {
        allow_left = 20000;
        catchupFanoutStep(t);
        replicas[1].pending = 0;
    }
    EXPECT_EQ(replicas[1].done_at, suffix_end);
    EXPECT_EQ(catchupStats.stalls, 0);
}

/* The server closed the waiter itself, for its output buffer limit: its next try is a full sync. */
TEST_F(CatchupFanoutTest, AWaiterClosedForItsOutputLimitGoesFullOnItsNextTry) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 4 * 1024 * 1024;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 100, 0);
    catchupFanoutStep(0);
    catchupFanoutMarkDropped(2);
    replicas[2].gone = true;
    runToEnd(1);
    EXPECT_EQ(replicas[1].done_at, suffix_end);
    EXPECT_EQ(catchupStats.fallbacks, 1);
    EXPECT_EQ(catchupFanoutJoin(3, nm(2).c_str(), ID_A, 100, 2), C_ERR);
}

/* A name taken again at the handoff can differ, such as "client id #N" once the socket is reset, and miss the hold. */
TEST_F(CatchupFanoutTest, HandoffUsesTheNameTheReplicaJoinedWith) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 4096;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    runToEnd(1);
    EXPECT_EQ(replicas[1].done_at, suffix_end);
    EXPECT_EQ(replicas[1].done_name, nm(1));
}

TEST_F(CatchupFanoutTest, MarkingAClientThatIsNotWaitingDoesNothing) {
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutMarkDropped(99);
    EXPECT_EQ(catchupStats.fallbacks, 0);
    EXPECT_EQ(catchupFanoutJoin(2, nm(1).c_str(), ID_A, 100, 0), C_OK);
}

/* Runs f with the server log sent to a file and returns what it logged. */
static std::string logged(const std::function<void()> &f) {
    /* make test-unit runs each test in its own process, in parallel, in one folder. */
    char path[64];
    snprintf(path, sizeof(path), "test_repl_fanout.%d.log", (int)getpid());
    char *saved = server.logfile;
    std::remove(path);
    server.logfile = path;
    f();
    server.logfile = saved;
    std::string out;
    if (FILE *fp = fopen(path, "r")) {
        char buf[4096];
        size_t n;
        while ((n = fread(buf, 1, sizeof(buf), fp)) > 0) out.append(buf, n);
        fclose(fp);
    }
    std::remove(path);
    return out;
}

TEST_F(CatchupFanoutTest, AReadErrorIsLogged) {
    read_fails = true;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 100, 0);
    std::string log = logged([] { catchupFanoutStep(1000000); });
    EXPECT_NE(log.find("read failed at offset 100"), std::string::npos) << log;
    EXPECT_NE(log.find("2 replica(s)"), std::string::npos) << log;
}

TEST_F(CatchupFanoutTest, ASlowReplicaDropIsLoggedWithItsName) {
    suffix_end = 100 + 80 * 1024 * 1024;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 100, 0);
    replicas[2].drains = false;
    std::string log = logged([this] { runToEnd(1000000); });
    ASSERT_TRUE(replicas[2].dropped);
    EXPECT_NE(log.find(nm(2)), std::string::npos) << log;
    EXPECT_EQ(log.find(nm(1)), std::string::npos) << log;
}

TEST_F(CatchupFanoutTest, DropAllIsLoggedOnlyWhenItClosesSomething) {
    EXPECT_EQ(logged([] { catchupFanoutDropAll(0); }), "");
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    std::string log = logged([] { catchupFanoutDropAll(0); });
    EXPECT_NE(log.find("1 replica(s)"), std::string::npos) << log;
}


/* 2,000 random runs of rates, copies, asks and step lengths: the bucket never grants more than the rate over the
 * elapsed time plus the one-second burst it starts with. */
TEST(CatchupBucketTest, RandomStepsNeverExceedTheRate) {
    unsigned seed = 12345;
    auto rnd = [&seed]() {
        seed = seed * 1103515245u + 12345u;
        return (long long)(seed >> 1);
    };
    for (int run = 0; run < 2000; run++) {
        catchupBucket b = {};
        long long rate = (run % 3 ? 1 + rnd() % 1000000 : 1 + rnd() % 4) * MiB;
        long long now = rnd() % 1000000000LL, start = now, granted = 0;
        b.last_us = now;
        for (int step = 0; step < 500; step++) {
            now += rnd() % (run % 2 ? 2000000 : 300);
            int copies = 1 + rnd() % 256;
            long long want = rnd() % (64 * MiB);
            long long each = catchupBucketTake(&b, rate, want, copies, now);
            ASSERT_GE(each, 0);
            ASSERT_LE(each, want);
            ASSERT_GE(b.tokens, 0);
            ASSERT_LE(b.tokens, rate * 1000000);
            granted += each * copies;
            ASSERT_LE((long double)granted, (long double)rate * (now - start) / 1e6L + rate) << "run " << run;
        }
    }
}

TEST_F(CatchupFanoutTest, FiftyGroupsShareTheCapAndAllFinish) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 50 * 100000;
    for (uint64_t id = 1; id <= 50; id++) catchupFanoutJoin(id, nm(id).c_str(), ID_A, 100 + (id - 1) * 100000, 0);
    for (long long t = 0; t < 600000000 && catchupFanoutGroupCount(); t += 100000) {
        allow_left = 200000;
        catchupFanoutStep(t);
        for (auto &kv : replicas) kv.second.pending = 0;
    }
    for (uint64_t id = 1; id <= 50; id++) EXPECT_EQ(replicas[id].done_at, suffix_end);
    EXPECT_EQ(catchupStats.stalls, 0);
    EXPECT_EQ(catchupStats.fallbacks, 0);
}

TEST_F(CatchupFanoutTest, FiveHundredReplicasShareOneRead) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 4 * MiB;
    for (uint64_t id = 1; id <= 500; id++) catchupFanoutJoin(id, nm(id).c_str(), ID_A, 100, 0);
    runToEnd(1);
    for (uint64_t id = 1; id <= 500; id++) ASSERT_EQ(replicas[id].done_at, suffix_end);
    EXPECT_EQ(catchupStats.disk_bytes_read, 4 * MiB);
    EXPECT_EQ(catchupStats.bytes_sent, 500 * 4 * MiB);
    EXPECT_EQ(catchupStats.waiters_coalesced, 499);
}

TEST_F(CatchupFanoutTest, AOneGiBGapIsReadOnce) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 1024 * MiB;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 100, 0);
    runToEnd(1);
    EXPECT_EQ(catchupStats.disk_bytes_read, 1024 * MiB);
    EXPECT_EQ(replicas[1].done_at, suffix_end);
    EXPECT_EQ(replicas[2].done_at, suffix_end);
}

/* Three groups share a cap twice the write rate, so each gets two thirds of the write rate: none gains on the
 * backlog and all three end in a full sync, though one at a time could have finished. */
TEST_F(CatchupFanoutTest, GroupsWhoseShareOfTheCapIsBelowTheWriteRateAllStall) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 3 * 1000000;
    for (uint64_t id = 1; id <= 3; id++) catchupFanoutJoin(id, nm(id).c_str(), ID_A, 100 + (id - 1) * 1000000, 0);
    long long t = 0;
    for (; t < 120000000 && catchupFanoutGroupCount(); t += 100000) {
        allow_left = 30000;
        suffix_end += 15000;
        catchupFanoutStep(t);
        for (auto &kv : replicas) kv.second.pending = 0;
    }
    EXPECT_LE(t, CATCHUP_STALL_US + 1000000);
    EXPECT_EQ(catchupStats.stalls, 3);
    for (uint64_t id = 1; id <= 3; id++) EXPECT_EQ(replicas[id].done_at, -1);
}

/* The delay is read every step, but only a group that has not started may wait on it: a newline in the middle of
 * the gap corrupts the replica's stream. A clock that steps back must not send it back either. */
TEST_F(CatchupFanoutTest, RaisingTheDelayAfterTheGroupStartedNeitherStopsItNorSendsNewlines) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 4 * MiB;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutStep(0);
    replicas[1].pending = 0;
    ASSERT_GT(replicas[1].received, 0);
    server.repl_catchup_delay_ms = 60000;
    for (long long t = 1500000; t < 6000000; t += 500000) {
        catchupFanoutStep(t);
        replicas[1].pending = 0;
        catchupFanoutStep(t - 1000000);
        replicas[1].pending = 0;
    }
    EXPECT_EQ(replicas[1].newlines, 0);
    EXPECT_EQ(replicas[1].received, 4 * MiB);
    EXPECT_EQ(replicas[1].done_at, suffix_end);
}

TEST_F(CatchupFanoutTest, AGroupWhoseWaitersAllLeaveBeforeItStartsIsNotCountedAsARead) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 200;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    replicas[1].gone = true;
    catchupFanoutStep(0);
    EXPECT_EQ(catchupFanoutGroupCount(), 0u);
    EXPECT_EQ(catchupStats.groups, 0);
}

/* The read has reached the backlog, but the replica stopped reading with gap bytes still queued: it is not a
 * replica yet, so repl-timeout must be applied here. */
TEST_F(CatchupFanoutTest, AWaiterThatStopsReadingAfterTheReadEndsIsDroppedAfterReplTimeout) {
    server.repl_timeout = 5;
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 4096;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    replicas[1].drains = false;
    catchupFanoutStep(0);
    ASSERT_EQ(replicas[1].received, 4096);
    for (long long t = 100000; t <= 5000000; t += 100000) catchupFanoutStep(t);
    EXPECT_FALSE(replicas[1].dropped);
    std::string log = logged([] {
        for (long long t = 5100000; t <= 6000000; t += 100000) catchupFanoutStep(t);
    });
    EXPECT_TRUE(replicas[1].dropped);
    EXPECT_EQ(replicas[1].done_at, -1);
    EXPECT_EQ(catchupFanoutGroupCount(), 0u);
    EXPECT_EQ(catchupStats.fallbacks, 1);
    EXPECT_EQ(catchupStats.stalls, 0);
    EXPECT_NE(log.find(nm(1)), std::string::npos) << log;
    EXPECT_NE(log.find("repl-timeout"), std::string::npos) << log;
    EXPECT_EQ(catchupFanoutJoin(2, nm(1).c_str(), ID_A, 100, 6000000), C_ERR);
}

TEST_F(CatchupFanoutTest, AWaiterFrozenMidGapOnAnIdlePrimaryIsTimedOutNotStalled) {
    server.repl_timeout = 5;
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 40 * MiB;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    replicas[1].drains = false;
    long long t = 0;
    for (; t < 30000000 && catchupFanoutGroupCount(); t += 100000) catchupFanoutStep(t);
    EXPECT_TRUE(replicas[1].dropped);
    EXPECT_GT(t, 5000000);
    EXPECT_LE(t, 5300000);
    EXPECT_EQ(catchupStats.stalls, 0);
    EXPECT_EQ(catchupStats.fallbacks, 1);
}

/* A waiter that drains a little each step is reading, however much is still queued. */
TEST_F(CatchupFanoutTest, AWaiterThatKeepsReadingSlowlyIsNotTimedOut) {
    server.repl_timeout = 1;
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 40 * MiB;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    replicas[1].drains = false;
    for (long long t = 0; t <= 10000000; t += 100000) {
        catchupFanoutStep(t);
        replicas[1].pending -= replicas[1].pending / 4;
    }
    EXPECT_FALSE(replicas[1].dropped);
    EXPECT_EQ(catchupFanoutGroupCount(), 1u);
}

/* With no writes the gap cannot grow, so a replica that stops reading for a while is not a stall. */
TEST_F(CatchupFanoutTest, ALoneWaiterFrozenOnAnIdlePrimaryUnderReplTimeoutResumes) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 40 * MiB;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutStep(0);
    replicas[1].pending = 0;
    replicas[1].drains = false;
    long long t = 100000;
    for (; t <= 12600000; t += 100000) catchupFanoutStep(t);
    EXPECT_FALSE(replicas[1].dropped);
    EXPECT_EQ(catchupStats.stalls, 0);
    replicas[1].drains = true;
    runToEnd(t);
    EXPECT_EQ(replicas[1].done_at, suffix_end);
    EXPECT_EQ(catchupStats.fallbacks, 0);
}

/* The bytes a group reads come after the hold's offset, so the hold must outlive catchup-hold-ttl until the
 * handoff removes it. */
TEST_F(CatchupFanoutTest, AHoldIsNotExpiredWhileItsReplicaCatchesUp) {
    list *saved_holds = server.catchup_holds;
    time_t saved_ttl = server.catchup_hold_ttl;
    char saved_replid[CONFIG_RUN_ID_SIZE + 1];
    memcpy(saved_replid, server.replid, sizeof(saved_replid));
    server.catchup_holds = listCreate();
    listSetFreeMethod(server.catchup_holds, zfree);
    memcpy(server.replid, ID_A, CONFIG_RUN_ID_SIZE + 1);
    server.catchup_hold_ttl = 1;
    server.unixtime = 1000;
    replHoldAdd(nm(1).c_str(), ID_A, 99);
    replHoldAdd(nm(2).c_str(), ID_A, 99);
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    server.unixtime = 1010;
    replHoldsPrune();
    EXPECT_TRUE(replHoldExists(nm(1).c_str()));
    EXPECT_FALSE(replHoldExists(nm(2).c_str()));
    catchupFanoutReset();
    replHoldsPrune();
    EXPECT_FALSE(replHoldExists(nm(1).c_str()));
    listRelease(server.catchup_holds);
    server.catchup_holds = saved_holds;
    server.catchup_hold_ttl = saved_ttl;
    memcpy(server.replid, saved_replid, sizeof(saved_replid));
}

TEST_F(CatchupFanoutTest, AGroupPinsItsCursorUntilItEnds) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 3 * CATCHUP_HIGH_WATER;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 100, 0);
    ASSERT_EQ(pins.size(), 1u);
    EXPECT_EQ(*pins.begin(), 100);
    catchupFanoutStep(0);
    ASSERT_EQ(pins.size(), 1u);
    EXPECT_EQ(*pins.begin(), 100 + CATCHUP_HIGH_WATER);
    runToEnd(0);
    EXPECT_TRUE(pins.empty());
}

TEST_F(CatchupFanoutTest, DroppingEveryGroupReleasesItsPin) {
    suffix_end = 5000;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutJoin(2, nm(2).c_str(), ID_A, 900, 0);
    EXPECT_EQ(pins.size(), 2u);
    catchupFanoutDropAll(0);
    EXPECT_TRUE(pins.empty());
}

TEST_F(CatchupFanoutTest, AReadStillBeingSpilledWaitsInsteadOfFallingBack) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 5000;
    backlog_start = 5000;
    spilled_to = 1100;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    for (int i = 0; i < 3; i++) {
        catchupFanoutStep(i);
        replicas[1].pending = 0;
    }
    EXPECT_EQ(replicas[1].received, 1000);
    EXPECT_FALSE(replicas[1].dropped);
    EXPECT_EQ(replicas[1].done_at, -1);
    EXPECT_EQ(catchupStats.fallbacks, 0);
    EXPECT_EQ(catchupFanoutStep(3), 1); /* comes straight back: nothing else wakes the loop when the spill lands */
    spilled_to = -1;
    runToEnd(10);
    EXPECT_EQ(replicas[1].received, 4900);
    EXPECT_EQ(replicas[1].done_at, 5000);
}

TEST_F(CatchupFanoutTest, AStepSaysWhetherItSentBytes) {
    server.repl_catchup_delay_ms = 0;
    suffix_end = 100 + 2 * CATCHUP_HIGH_WATER;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    allow_left = 4096;
    EXPECT_EQ(catchupFanoutStep(0), 1);
    EXPECT_EQ(catchupFanoutStep(1), 0); /* the cap has nothing left to give */
    allow_left = -1;
    EXPECT_EQ(catchupFanoutStep(2), 1);
}

TEST_F(CatchupFanoutTest, AGroupStartsOnceNoReplicaThatCouldJoinIsStillAway) {
    suffix_end = 200;
    catchupFanoutJoin(1, nm(1).c_str(), ID_A, 100, 0);
    catchupFanoutStep(1);
    EXPECT_FALSE(replicas[1].accepted);
    EXPECT_EQ(awaited_for, nm(1));
    away = 0;
    catchupFanoutStep(2);
    EXPECT_TRUE(replicas[1].accepted);
    EXPECT_EQ(replicas[1].received, 100);
}
