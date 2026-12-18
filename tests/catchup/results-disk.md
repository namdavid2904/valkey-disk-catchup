# Disk catch-up results

Stock 9.1.3 and the disk catch-up build, tested back to back on one machine. Other workloads can increase recovery time and reduce throughput.
Dataset 256 MiB from `DEBUG POPULATE`, 1 KiB values, 10 MiB backlog unless a row says otherwise. Each row is
the median of 3 runs with the range in brackets. Gaps and bytes are in MB of 1,000,000 bytes; backlog and
file sizes are in MiB, as Valkey reads `10mb`. The disk rows set `--repl-suffix-max-bytes 128mb`, the size of
the larger stock backlog. All 81 runs ended with `DEBUG DIGEST` equal on the primary and every replica.
`recovery_ms` is read by polling about every 60 ms, so the partial rows are at the timer's resolution.

## Gap size vs recovery, one replica

| gap | build | answer | bytes sent | read from disk | recovery |
| --- | --- | --- | --- | --- | --- |
| 21.9 MB | stock | full | 32.7 MB | none | 6.6 s (6.6 to 6.6) |
| 21.9 MB | stock, 128 MiB backlog | partial | 21.9 MB | none | 66 ms (64 to 70) |
| 21.9 MB | this build, file off | full | 32.7 MB | none | 5.6 s (5.6 to 6.6) |
| 21.9 MB | this build, disk | partial | 21.9 MB | 11.4 MB | 71 ms (67 to 133) |
| 54.7 MB | stock | full | 63.7 MB | none | 6.6 s (6.6 to 6.6) |
| 54.7 MB | stock, 128 MiB backlog | partial | 54.7 MB | none | 187 ms (132 to 187) |
| 54.7 MB | this build, file off | full | 63.7 MB | none | 6.6 s (6.6 to 6.7) |
| 54.7 MB | this build, disk | partial | 54.7 MB | 44.2 MB | 128 ms (66 to 189) |
| 109.5 MB | stock | full | 113.2 MB | none | 6.7 s (6.6 to 6.7) |
| 109.5 MB | stock, 128 MiB backlog | partial | 109.5 MB | none | 250 ms (122 to 251) |
| 109.5 MB | this build, file off | full | 113.2 MB | none | 6.7 s (6.7 to 6.7) |
| 109.5 MB | this build, disk | partial | 109.5 MB | 99.0 MB | 184 ms (129 to 241) |

Disk catch-up sends exactly the gap. The part still in the 10 MiB backlog comes from memory, and the rest is
read from the file. A full sync includes the default 5 s `repl-diskless-sync-delay`.

## Replicas that missed the same gap

| replicas | build | answer | bytes sent | read from disk | recovery |
| --- | --- | --- | --- | --- | --- |
| 1 | stock | full | 63.7 MB | none | 6.6 s (6.6 to 6.6) |
| 1 | this build, disk | partial | 54.7 MB | 44.2 MB | 128 ms (66 to 189) |
| 2 | stock | 2 full | 127.4 MB | none | 5.5 s (5.5 to 6.7) |
| 2 | this build, disk | 2 partial | 109.5 MB | 44.2 MB | 128 ms (72 to 132) |
| 3 | stock | 3 full | 191.0 MB | none | 6.6 s (6.6 to 6.6) |
| 3 | this build, disk | 3 partial | 164.2 MB | 44.2 MB | 204 ms (141 to 216) |

The file is read once however many replicas ask for the same gap.

## Cases with no gain

| case | build | answer | bytes sent | read from disk | recovery |
| --- | --- | --- | --- | --- | --- |
| gap inside the backlog | stock | partial | 5.5 MB | none | 69 ms (66 to 71) |
| gap inside the backlog | this build, disk | partial | 5.5 MB | none | 75 ms (68 to 78) |
| gap past a 16 MiB file | stock | full | 63.7 MB | none | 6.6 s (6.6 to 6.6) |
| gap past a 16 MiB file | this build, `--repl-suffix-max-bytes 16mb` | full | 63.7 MB | none | 5.6 s (5.6 to 6.6) |

## Bandwidth cap and the replica that stayed connected

`INSYNC=1` adds a replica that never disconnects and times SET plus `WAIT 1` on the primary during recovery.
The window is the recovery itself, so the disk rows without a cap hold about a tenth of a second of samples
against more than 6 s for stock, and their p99 is close to their maximum.

| build | answer | recovery | in-sync p99 |
| --- | --- | --- | --- |
| stock | full | 6.6 s (6.6 to 6.6) | 11.9 ms (6.3 to 41.1) |
| this build, disk | partial | 124 ms (72 to 128) | 46.0 ms (43.5 to 46.7) |
| this build, disk, `--repl-catchup-max-mib-per-sec 20` | partial | 1.1 s (1.1 to 1.2) | 43.0 ms (42.8 to 46.7) |

Without the in-sync replica, the 20 MiB/s cap gave 1.2 s (1.2 to 1.2) for the 54.7 MB gap: 44.2 MB from the
file under the cap, starting with one second of saved-up allowance.

## Steady state, two replicas connected

`bench.sh steady 300000`: 50 clients, 1 KiB SET.

| build | SET/s | p99 latency | used_memory |
| --- | --- | --- | --- |
| stock | 139,991 (139,082 to 142,518) | 0.63 ms (0.47 to 0.78) | 349.47 MB |
| this build, file off | 140,713 (137,300 to 145,490) | 0.78 ms (0.76 to 0.81) | 349.48 MB |
| this build, disk | 138,760 (134,710 to 141,243) | 0.49 ms (0.46 to 0.56) | 349.47 MB |

With every replica connected nothing is held, so the file stays empty and no catch-up bytes are read.
