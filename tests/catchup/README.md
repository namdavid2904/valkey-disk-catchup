# Catch-up benchmarks

`bench.sh` starts a primary and replicas on local ports, loads a dataset with
`DEBUG POPULATE`, and measures one scenario. Each run starts fresh servers in a
temp folder and removes them at the end.

```sh
make -C src valkey-server valkey-cli valkey-benchmark
export VALKEY_SRC=$PWD/src
tests/catchup/bench.sh gap 50        # one replica misses 50 MiB of writes
tests/catchup/bench.sh gap 50 3      # three replicas miss the same 50 MiB
INSYNC=1 tests/catchup/bench.sh gap 50 3   # plus in-sync replica latency during recovery
RPS=5000 tests/catchup/bench.sh gap 20     # 20 MiB written at about 5 MiB/s, a 4 s outage
tests/catchup/bench.sh steady        # SET throughput and latency, 2 replicas attached
```

`gap` waits until every replica has acknowledged the primary's offset (a disk
catch-up build answers DISK only to a replica that has), stops the replica
processes, drops their connections from the primary, writes `<gap-mb>` MiB of
SET values, then resumes the replicas and times how long it takes until every
replica has applied everything written before the resume.
It prints one CSV row:

| column | meaning |
| --- | --- |
| `gap_bytes` | replication stream bytes written while the replicas were away |
| `replicas`, `backlog`, `dataset_mb` | the run's settings: replicas that missed the gap, `BACKLOG`, and `DATASET_MB` |
| `rps`, `away_ms` | write rate cap during the outage (0 = as fast as possible) and how long the replicas were away |
| `full_syncs`, `partial_syncs` | how the primary answered the reconnects |
| `repl_out_bytes` | bytes the primary sent to replicas during recovery: `total_net_repl_output_bytes`, plus `catchup_bytes_sent` on builds that have it, since a disk catch-up sends the gap before the client is flagged as a replica |
| `disk_bytes_read` | suffix bytes read for catch-up (blank on builds without the disk catch-up INFO fields) |
| `recovery_ms` | resume to fully caught up, read by polling: each check reads the replica's `INFO` twice and then waits 50 ms, so a value can run over the true time by up to one check (93 ms each when measured) |
| `digest_match` | 1 if `DEBUG DIGEST` on every replica equals the primary's after recovery, else 0 (a wrong-history apply shows here) |
| `insync_p50_ms`, `insync_p99_ms`, `insync_max_ms` | with `INSYNC=1`, SET plus `WAIT 1` latency on the primary during recovery, served by a replica that never disconnected |

Settings come from the environment:

| variable | default | meaning |
| --- | --- | --- |
| `VALKEY_SRC` | required | folder with the three binaries |
| `BACKLOG` | `10mb` | primary `repl-backlog-size` |
| `DATASET_MB` | `256` | dataset size in MiB, which is what a full sync sends |
| `VALUE` | `1024` | value size in bytes |
| `PRIMARY_ARGS` | empty | extra primary config, for example `--repl-catchup-max-mib-per-sec 50` |
| `REPLICAS` | `2` | replicas attached during `steady` |
| `RPS` | `0` | SETs per second while the replicas are away (`valkey-benchmark --rps`), 0 = no limit |
| `INSYNC` | `0` | 1 adds a replica that stays connected and probes its latency (needs `python3`) |
| `BASE_PORT` | `21600` | primary port; replicas use the next ports |
| `WAIT_S` | `300` | how long any wait (server start, sync, catch-up) may take before the run fails and names what it was waiting for |

## Demo

Build stock Valkey 9.1.3 and the disk catch-up branch using the build command
above. Pass the `src` directory from each build to the demo.

```sh
sh tests/catchup/demo.sh tests/catchup /path/to/stock/src /path/to/disk-catchup/src
```

The demo runs both builds side by side on ports starting at 21600 and 23600.
It reports recovery time, bytes sent, and whether each replica's data digest
matches its primary. The defaults are one replica and a 50 MiB write gap.
Pass the replica count and gap in MiB as the fourth and fifth arguments to
change them. Set `DATASET_MB=1024` to use the dataset size from the recorded
demo.

## Baselines

Run each scenario against three baselines:

1. Stock 9.1.3 with the 10 MiB backlog: build the `9.1` branch and point
   `VALKEY_SRC` at it.
2. Stock with the backlog raised to the disk cap: same build with
   `BACKLOG=<cap>`.
3. The disk catch-up build with the suffix off (full sync whenever the backlog
   misses).

`DEBUG POPULATE` values compress well, so a full sync sends a much smaller RDB
than the dataset size. Add `PRIMARY_ARGS="--rdbcompression no"` for the
worst case. Full syncs also wait the default 5 s `repl-diskless-sync-delay`
unless `PRIMARY_ARGS` sets it. Compare against both: the default, and
`PRIMARY_ARGS="--repl-diskless-sync-delay 0"` for a full sync with no wait.
`results-stock.md` has the two side by side.

A single-replica `gap` run compares `repl_out_bytes` and `recovery_ms` against
`gap_bytes` as the gap grows past 10 MiB. The write-rate sweep runs `gap` at
three or more `RPS` values and outage lengths (gap = rate times outage) to find
where the 10 MiB backlog stops being enough. `steady` compares throughput and
p50/p99 latency, and checks that `used_memory` matches stock and
`catchup_disk_bytes_read` stays 0 (it counts catch-up reads; the suffix
file's size needs the suffix file's own INFO field). A multi-replica
`gap` run compares `disk_bytes_read` with one copy of the gap as `replicas`
grows, and `insync_p99_ms` against the same run on stock (target: within 5%,
judged over three or more runs each, since on stock the p99 moved from 13 to
41 ms between identical runs).

## The catch-up configs on a DISK build

Both are read by the primary only, so pass them in `PRIMARY_ARGS`. Stock
builds reject them.

- `repl-catchup-max-mib-per-sec`: the most catch-up traffic the primary
  sends per second, in MiB (1,048,576 bytes), shared by every replica
  catching up. Live replication is never capped. At 20 with 3 replicas in a
  `gap 100 3` run, each gets about 6.7 MiB/s, so its 109,465,623-byte gap
  takes about 16 s. 0, the default, means no cap. A cap below the
  primary's write rate never closes the gap, so a catch-up that has not
  gained on the backlog for 10 s ends in a full sync and INFO
  `catchup_stalls` counts it.
- `repl-catchup-delay-ms`: how long the first replica waits for others that
  missed the same bytes, so they share one read of the suffix file. The
  default is 1000 and the maximum 60000. Every recovery is up to this much
  longer.

  Example from a stand-in, not the real suffix reader: these numbers come
  from a test build that keeps the replication stream in memory and serves
  it as if it were the suffix file. That build is not part of any PR, and
  the numbers will change once the real suffix reader exists. In a
  `gap 50 3` run on it, the default 1000 let the three replicas share one
  read: 44,232,146 suffix bytes read (the gap less what the backlog still
  held) for 164,198,469 sent, all caught up in 1,517 ms. At 0 each replica
  read alone: 132,696,438 bytes read, caught up in 662 ms.

## No-gain cases

Cases where disk catch-up should not help, and should then behave like stock:

| case | how to run it | expected |
| --- | --- | --- |
| gap still inside the backlog | `gap 5` with the default 10 MiB backlog | MEMORY: `partial_syncs` = replicas, `disk_bytes_read` 0, same time as stock |
| gap past the disk cap | `gap` larger than the suffix cap | FULL: same bytes and time as stock |
| one replica, no others to share with | `gap 50 1` | one group, `catchup_waiters_coalesced` 0, no gain from sharing |

Stock results on one laptop are in `results-stock.md`.

`test-bench.sh` checks the script itself: that every file this README names
exists, that every column of the `gap` row is described above, that
`bench.sh` rejects any command but `gap` and `steady`, refuses a port
something already answers on, exits 143 on SIGTERM without leaving servers
behind, gives up on a stuck wait after `WAIT_S` and names what it waited for,
fails at once and names the server when one exits, at startup or mid-run,
keeps that server's log, fails a `steady` run that lost a replica,
waits at least `WAIT_S` before giving up on one that runs, reports at least
the gap once per replica in `repl_out_bytes`, and gives numeric timings
without GNU `date`.
Run it with the same `VALKEY_SRC`; on a DISK build add `TEST_BACKLOG=1mb` so
the byte check takes the disk path. It uses ports `TEST_PORT` (default
21700) to `TEST_PORT` + 71 and stops if something already answers on
`TEST_PORT`.
