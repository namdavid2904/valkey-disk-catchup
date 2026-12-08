# Stock 9.1.3 baselines

Built from `disk-catchup` (stock 9.1.3) and run on 2026-12-06 on an 8-core
x86 laptop that was also running other jobs. Each table gives the load
average during its runs, and timings move with it, so read single runs as
rough sizes. Dataset 256 MiB from `DEBUG POPULATE`, 1 KiB values. Gaps and
bytes sent in the first four tables are in MB of 1,000,000 bytes, with the
exact byte count where it matters. Backlog and dataset sizes, and the
write-rate and in-sync tables, are in MiB (1,048,576 bytes), as Valkey reads
`10mb`. Every run's data matched the primary after recovery (`DEBUG DIGEST`).

The rows were made with `bench.sh` as of commits `2ecddce0b` and `26cea4be5`.
Its later changes (the ACK wait before the cut, the `WAIT_S` minimum, the
command check, the cleanup list) do not change what it measures on stock: a
rerun of every row on 2026-12-08 with the current script, at load average
2.8 to 20.7, gave the same answer (partial or full) and the same gap bytes on
every row, bytes sent within 0.2% of the tables, and recoveries of 106 to
414 ms for partial resyncs and 2.1 to 13.0 s for full syncs.

## Gap size vs recovery

One run per row, load average 5 to 8 for the 10 MiB rows and 16 to 20 for
the 128 MiB rows.

| gap | backlog | answer | bytes sent | recovery |
| --- | --- | --- | --- | --- |
| 5.5 MB (5,473,303 bytes) | 10 MiB | partial | 5.5 MB | 110 ms |
| 21.9 MB (21,893,143 bytes) | 10 MiB | full | 32.7 MB | 8.1 s |
| 54.7 MB (54,732,823 bytes) | 10 MiB | full | 63.7 MB | 8.5 s |
| 109.5 MB (109,465,623 bytes) | 10 MiB | full | 113.2 MB | 20.7 s |
| 21.9 MB | 128 MiB | partial | 21.9 MB | 177 ms |
| 54.7 MB | 128 MiB | partial | 54.7 MB | 266 ms |
| 109.5 MB | 128 MiB | partial | 109.5 MB | 448 ms |

Once the gap passes the 10 MiB backlog, stock falls back to a full sync. The
full sync rows include the default 5 s `repl-diskless-sync-delay`; the
109.5 MB row also took 9.4 s to write its gap under the higher load, and its
recovery ran long with it. The RDB is small here because `DEBUG POPULATE`
values compress well. With `--rdbcompression no` the 54.7 MB gap sent
324.1 MB (324,081,881 bytes) in 9.1 s, and 6.1 s with the delay set to 0.

The 128 MiB backlog rows are baseline 2 (a bigger backlog). They are what
DISK catch-up should get close to, without keeping 128 MiB of backlog in
memory.

## Full sync without the diskless delay

Most of the full sync time above is the default 5 s
`repl-diskless-sync-delay`. `gap 20`, the three rows run in turn three times
(load average 4.6 to 6.8):

| gap | backlog | answer | diskless delay | bytes sent | recovery, runs 1, 2, 3 |
| --- | --- | --- | --- | --- | --- |
| 21.9 MB | 10 MiB | full | 5 s (default) | 32.7 to 32.8 MB | 7,013, 8,143, 6,945 ms |
| 21.9 MB | 10 MiB | full | 0 | 32.7 to 32.8 MB | 3,146, 2,086, 2,092 ms |
| 21.9 MB | 128 MiB | partial | none | 21.9 MB | 225, 176, 95 ms |

Taking each round's runs together, a full sync of this gap with no delay
takes 12 to 22 times as long as the partial resync, and 31 to 73 times with
the default delay. The partial resync time moved the most between rounds.

## Replicas missing the same gap

One run per row, load average 9.6 to 13.

| replicas | gap | answer | bytes sent | recovery |
| --- | --- | --- | --- | --- |
| 1 | 54.7 MB | 1 full | 63.7 MB | 8.1 s |
| 3 | 54.7 MB | 3 full | 191.0 MB | 9.4 s |

## Steady state

`bench.sh steady 300000`, 2 replicas attached, 50 clients, 1 KiB SETs, four
runs:

| load average | SET/s | p50 | p99 | `used_memory` |
| --- | --- | --- | --- | --- |
| about 4 | 46,140 to 51,626 | 0.615 to 0.679 ms | 1.255 to 1.583 ms | 349,437,272 bytes (one of the two runs printed it) |
| about 9 | 34,161 to 37,166 | 0.815 to 0.847 ms | 2.183 to 2.911 ms | 349,430,744 and 349,435,416 bytes |

`used_memory` is 349.4 MB, or 333.2 MiB, in every run that printed it, with
the 10 MiB backlog. Throughput and latency moved with the load.

## Write rate and outage length

`RPS=<rate×1024> bench.sh gap <rate×seconds>`, 10 MiB backlog, one run per
row (load average 4.0 to 6.9). Sizes and rates here are in MiB (1,048,576
bytes), the unit of `repl-backlog-size 10mb`.

| rate | outage | gap | answer | bytes sent | recovery |
| --- | --- | --- | --- | --- | --- |
| 2 MiB/s | 1.0 s | 2.1 MiB | partial | 2.1 MiB | 0.02 s |
| 2 MiB/s | 2.0 s | 4.2 MiB | partial | 4.2 MiB | 0.10 s |
| 2 MiB/s | 4.0 s | 8.4 MiB | partial | 8.4 MiB | 0.11 s |
| 2 MiB/s | 8.0 s | 16.7 MiB | full | 27.2 MiB | 8.07 s |
| 5 MiB/s | 1.0 s | 5.2 MiB | partial | 5.2 MiB | 0.09 s |
| 5 MiB/s | 2.0 s | 10.4 MiB | full | 21.2 MiB | 7.00 s |
| 5 MiB/s | 4.0 s | 20.9 MiB | full | 31.2 MiB | 7.95 s |
| 5 MiB/s | 8.0 s | 41.8 MiB | full | 51.0 MiB | 7.17 s |
| 10 MiB/s | 1.0 s | 10.4 MiB | full | 21.2 MiB | 6.92 s |
| 10 MiB/s | 2.0 s | 20.9 MiB | full | 31.2 MiB | 7.12 s |
| 10 MiB/s | 4.0 s | 41.8 MiB | full | 51.0 MiB | 7.02 s |
| 10 MiB/s | 8.0 s | 83.5 MiB | full | 89.5 MiB | 7.19 s |

The 10 MiB backlog stops being enough as soon as the gap passes 10 MiB: 8.4 MiB
stays partial at 2 MiB/s, and 10.4 MiB goes full at both 5 and 10 MiB/s. That is
an outage of about 5 s at 2 MiB/s, 2 s at 5 MiB/s and 1 s at 10 MiB/s. Every full
sync takes 7 to 8 s whatever the gap, most of it the 5 s diskless delay.

## In-sync replica latency during recovery

`INSYNC=1 bench.sh gap 50 <replicas>`: one more replica stays connected while
the others recover, and SET plus `WAIT 1` is timed every 10 ms. Three runs of
each row (load average 3 to 4).

| replicas | gap | answer | bytes sent | recovery | in-sync p50 | in-sync p99 | in-sync max |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 52.2 MiB | 1 full | 60.7 to 60.9 MiB | 7.19 to 8.79 s | 0.282 to 0.299 ms | 15.6 to 40.8 ms | 41.6 to 45.1 ms |
| 3 | 52.2 MiB | 3 full | 182.2 to 182.3 MiB | 7.21 to 9.02 s | 0.281 to 0.315 ms | 13.2 to 40.5 ms | 41.2 to 42.1 ms |

On stock the recovering replicas take full syncs. The in-sync replica's p50
stays near 0.3 ms, but its p99 moved from 13 to 41 ms between identical runs,
so compare the DISK build against the range over several runs, not one run.
