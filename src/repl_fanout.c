#include "server.h"
#include "repl_fanout.h"

/* Grants each of copies receivers up to want bytes at rate bytes/s in total, bursting at most one second
 * of rate, and returns the bytes per receiver. Rate 0 is unlimited. Tokens are byte-microseconds, so steps
 * shorter than a byte's worth of time still add up, and what can't be split across copies stays for the
 * next call. At the top rate a second of tokens is about 1.05e18, under LLONG_MAX even doubled. */
long long catchupBucketTake(catchupBucket *b, long long rate, long long want, int copies, long long now_us) {
    if (rate <= 0) return want;
    long long elapsed = now_us - b->last_us;
    if (elapsed < 0) elapsed = 0;
    if (elapsed > 1000000) elapsed = 1000000;
    b->last_us = now_us;
    long long full = rate * 1000000;
    b->tokens += elapsed * rate;
    if (b->tokens > full) b->tokens = full;
    long long each = b->tokens / 1000000 / copies;
    if (each > want) each = want;
    b->tokens -= each * copies * 1000000;
    return each;
}

/* The server's one bucket, at the current repl-catchup-max-mib-per-sec. */
long long catchupAllowance(long long want, int copies, long long now_us) {
    static catchupBucket bucket;
    return catchupBucketTake(&bucket, (long long)server.repl_catchup_max_mib_per_sec * 1024 * 1024, want, copies, now_us);
}
