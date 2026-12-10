# Shared catch-up read: the configs, the INFO counters, a gap past the backlog
# with the suffix file off (full sync, no catch-up bytes read) and with it on
# (replicas that missed the same gap share one read of the file).

proc fanout_counters {r} {
    set out {}
    foreach f {catchup_groups_in_progress catchup_disk_bytes_read catchup_bytes_sent
               catchup_shared_reads catchup_waiters_coalesced catchup_fallbacks catchup_stalls} {
        lappend out [status $r $f]
    }
    return $out
}

start_server {tags {"repl external:skip"} overrides {save {}}} {
    set primary [srv 0 client]
    set primary_host [srv 0 host]
    set primary_port [srv 0 port]

    test {Catch-up configs round trip and reject bad values} {
        assert_equal 1000 [lindex [$primary config get repl-catchup-delay-ms] 1]
        $primary config set repl-catchup-delay-ms 0
        assert_equal 0 [lindex [$primary config get repl-catchup-delay-ms] 1]
        assert_error {*} {$primary config set repl-catchup-delay-ms -1}
        assert_error {*} {$primary config set repl-catchup-delay-ms 60001}
        $primary config set repl-catchup-delay-ms 1000
    }

    test {The catch-up cap is set in MiB per second} {
        assert_equal 0 [lindex [$primary config get repl-catchup-max-mib-per-sec] 1]
        $primary config set repl-catchup-max-mib-per-sec 20
        assert_equal 20 [lindex [$primary config get repl-catchup-max-mib-per-sec] 1]
        assert_error {*} {$primary config set repl-catchup-max-mib-per-sec -1}
        assert_error {*} {$primary config set repl-catchup-max-mib-per-sec 1000001}
        assert_equal {} [$primary config get repl-catchup-max-mbps]
        $primary config set repl-catchup-max-mib-per-sec 0
    }

    test {Catch-up counters start at zero} {
        assert_equal {0 0 0 0 0 0 0} [fanout_counters $primary]
    }

    start_server {overrides {save {}}} {
        set r1 [srv 0 client]
        set r1_pid [srv 0 pid]
        start_server {overrides {save {}}} {
            set r2 [srv 0 client]
            set r2_pid [srv 0 pid]

            $primary config set repl-backlog-size 1mb
            $primary config set repl-diskless-sync-delay 0
            $r1 replicaof $primary_host $primary_port
            $r2 replicaof $primary_host $primary_port
            wait_for_ofs_sync $primary $r1
            wait_for_ofs_sync $primary $r2

            test {Connected replicas under writes do no catch-up work} {
                for {set i 0} {$i < 2000} {incr i} { $primary set k$i [string repeat x 100] }
                wait_for_ofs_sync $primary $r1
                wait_for_ofs_sync $primary $r2
                assert_equal {0 0 0 0 0 0 0} [fanout_counters $primary]
            }

            test {Two replicas past the backlog fall back to full sync with the suffix off} {
                set full_before [status $primary sync_full]
                pause_process $r1_pid
                pause_process $r2_pid
                $primary client kill type replica
                for {set i 0} {$i < 3000} {incr i} { $primary set g$i [string repeat y 1000] }
                resume_process $r1_pid
                resume_process $r2_pid
                wait_for_ofs_sync $primary $r1
                wait_for_ofs_sync $primary $r2
                assert_equal [expr {$full_before + 2}] [status $primary sync_full]
                assert_equal {0 0 0 0 0 0 0} [fanout_counters $primary]
            }
        }
    }
}

proc fanout_replica_offsets {primary} {
    set offs {}
    foreach {_ off} [regexp -all -inline {slave[0-9]+:[^\r\n]*offset=([0-9]+)} [$primary info replication]] {
        lappend offs $off
    }
    return $offs
}

# A hold is recorded at a replica's last ACK, and two replicas share a read only
# if they ask for the same offset.
proc fanout_wait_acked {primary n} {
    $primary incr fanout-ack-counter
    wait_for_condition 100 100 {
        [fanout_replica_offsets $primary] eq [lrepeat $n [status $primary master_repl_offset]]
    } else {
        fail "Replicas did not acknowledge the primary offset"
    }
}

proc fanout_cut_and_write {primary pids mib} {
    set start [status $primary master_repl_offset]
    set holds [status $primary catchup_holds]
    foreach pid $pids { pause_process $pid }
    $primary client kill type replica
    wait_for_condition 50 100 {
        [status $primary connected_slaves] == 0
    } else {
        fail "Replicas were not dropped"
    }
    assert_equal [expr {$holds + [llength $pids]}] [status $primary catchup_holds]
    set val [string repeat z 1000]
    for {set i 0} {$i < $mib * 1000} {incr i} { $primary set gap$i $val }
    wait_for_condition 100 100 {
        [status $primary repl_backlog_first_byte_offset] > $start + 1 &&
        [status $primary repl_suffix_base_offset] + [status $primary repl_suffix_length] > $start + 1
    } else {
        fail "The gap was not spilled to the suffix file"
    }
}

start_server {tags {"repl external:skip"} overrides {save {} repl-suffix-max-bytes 67108864 repl-backlog-size 1mb}} {
    set primary [srv 0 client]
    set primary_host [srv 0 host]
    set primary_port [srv 0 port]
    $primary config set repl-diskless-sync-delay 0

    start_server {overrides {save {}}} {
        set r1 [srv 0 client]
        set r1_pid [srv 0 pid]
        start_server {overrides {save {}}} {
            set r2 [srv 0 client]
            set r2_pid [srv 0 pid]

            $r1 replicaof $primary_host $primary_port
            $r2 replicaof $primary_host $primary_port
            wait_for_condition 100 100 {
                [status $primary connected_slaves] == 2
            } else {
                fail "Replicas did not connect"
            }

            test {Two replicas that missed the same gap share one read of the suffix file} {
                # Both reconnects must land inside the window, whenever each replica's cron runs.
                $primary config set repl-catchup-delay-ms 3000
                fanout_wait_acked $primary 2
                set full_before [status $primary sync_full]
                lassign [fanout_counters $primary] _ read0 sent0 reads0 joined0 fallbacks0 _

                fanout_cut_and_write $primary [list $r1_pid $r2_pid] 4
                resume_process $r1_pid
                resume_process $r2_pid
                wait_for_condition 200 100 {
                    [status $primary connected_slaves] == 2 && [status $primary repl_suffix_serve] == 0
                } else {
                    fail "Replicas did not catch up from disk"
                }
                wait_for_ofs_sync $primary $r1
                wait_for_ofs_sync $primary $r2

                lassign [fanout_counters $primary] _ read1 sent1 reads1 joined1 fallbacks1 _
                assert_equal $full_before [status $primary sync_full]
                assert_equal 1 [expr {$reads1 - $reads0}]
                assert_equal 1 [expr {$joined1 - $joined0}]
                assert_equal $fallbacks0 $fallbacks1
                assert {$read1 - $read0 > 2 * 1024 * 1024}
                assert_equal [expr {2 * ($read1 - $read0)}] [expr {$sent1 - $sent0}]
                assert_equal [$primary debug digest] [$r1 debug digest]
                assert_equal [$primary debug digest] [$r2 debug digest]
                assert_equal 0 [status $primary catchup_holds]
                $primary config set repl-catchup-delay-ms 1000
            }

            test {The cap bounds the bytes sent to every replica of a shared read} {
                set cap [expr {2 * 1024 * 1024}]
                $primary config set repl-catchup-max-mib-per-sec 2
                $primary config set repl-catchup-delay-ms 3000
                fanout_wait_acked $primary 2
                set full_before [status $primary sync_full]
                lassign [fanout_counters $primary] _ read0 sent0 _ _ fallbacks0 _

                fanout_cut_and_write $primary [list $r1_pid $r2_pid] 5
                set t0 [clock milliseconds]
                resume_process $r1_pid
                resume_process $r2_pid
                wait_for_condition 300 100 {
                    [status $primary connected_slaves] == 2 && [status $primary repl_suffix_serve] == 0
                } else {
                    fail "Replicas did not catch up from disk under the cap"
                }
                set elapsed [expr {[clock milliseconds] - $t0}]
                wait_for_ofs_sync $primary $r1
                wait_for_ofs_sync $primary $r2

                lassign [fanout_counters $primary] _ read1 sent1 _ _ fallbacks1 _
                set sent [expr {$sent1 - $sent0}]
                assert_equal $full_before [status $primary sync_full]
                assert_equal $fallbacks0 $fallbacks1
                assert_equal [expr {2 * ($read1 - $read0)}] $sent
                # The bucket holds at most one second of the cap, so t seconds send at most cap * (t + 1).
                assert {$elapsed >= 1000.0 * $sent / $cap - 1000}
                if {$::verbose} { puts "capped catch-up: $sent bytes to 2 replicas in $elapsed ms at $cap bytes/s" }
                assert_equal [$primary debug digest] [$r1 debug digest]
                assert_equal [$primary debug digest] [$r2 debug digest]
                $primary config set repl-catchup-max-mib-per-sec 0
                $primary config set repl-catchup-delay-ms 1000
            }

            test {A replica cut off alone does not wait for one that dropped long before} {
                # Replicas count as cut off together when they dropped within repl-timeout of each other.
                $primary config set repl-timeout 3
                $primary config set repl-catchup-delay-ms 30000
                fanout_wait_acked $primary 2
                set full_before [status $primary sync_full]
                set reads_before [status $primary catchup_shared_reads]
                $r2 replicaof no one
                wait_for_condition 50 100 {
                    [status $primary connected_slaves] == 1 && [status $primary catchup_holds] == 1
                } else {
                    fail "The replica that left has no hold"
                }
                after 4100

                fanout_wait_acked $primary 1
                fanout_cut_and_write $primary [list $r1_pid] 3
                resume_process $r1_pid
                wait_for_condition 100 100 {
                    [status $primary connected_slaves] == 1 && [status $primary repl_suffix_serve] == 0
                } else {
                    fail "The replica waited for one that is not coming back"
                }
                wait_for_ofs_sync $primary $r1
                assert_equal $full_before [status $primary sync_full]
                assert_equal [expr {$reads_before + 1}] [status $primary catchup_shared_reads]
                assert_equal [$primary debug digest] [$r1 debug digest]
                $primary config set repl-timeout 60
                $primary config set repl-catchup-delay-ms 1000
            }
        }
    }
}
