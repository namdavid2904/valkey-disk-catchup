/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "generated_wrappers.hpp"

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
