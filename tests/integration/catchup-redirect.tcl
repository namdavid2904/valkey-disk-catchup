# Person 3: bounded peer range catch-up.

proc catchup_wait_for_replica {primary} {
    wait_for_condition 100 50 {
        [status $primary connected_slaves] >= 1
    } else {
        fail "Sibling did not connect to the primary"
    }
}

proc catchup_wait_for_sibling_offset {primary sibling} {
    wait_for_condition 100 50 {
        [status $sibling master_repl_offset] >= [status $primary master_repl_offset]
    } else {
        fail "Sibling did not catch up to the primary"
    }
}

proc catchup_replica_ack_offset {primary replica_port} {
    foreach line [split [$primary info replication] "\n"] {
        if {![regexp {^slave[0-9]+:(.*)$} $line -> fields]} continue
        if {![regexp {(^|,)port=([0-9]+)(,|$)} $fields -> _ port] || $port != $replica_port} continue
        if {[regexp {(^|,)offset=([0-9]+)(,|$)} $fields -> _ offset]} { return $offset }
    }
    return -1
}

proc catchup_wait_for_sibling_advertisement {primary sibling sibling_port} {
    set expected_offset [status $primary master_repl_offset]
    wait_for_condition 200 50 {
        [status $sibling master_repl_offset] >= $expected_offset &&
        [catchup_replica_ack_offset $primary $sibling_port] >= $expected_offset
    } else {
        fail "Sibling did not advertise the caught-up range to the primary"
    }
}

proc catchup_wait_for_replica_sync {primary replica} {
    wait_for_condition 200 50 {
        [status $replica master_link_status] eq "up" &&
        [status $replica master_sync_in_progress] == 0 &&
        [status $replica master_repl_offset] == [status $primary master_repl_offset]
    } else {
        fail "Replica did not complete initial synchronization"
    }
}

proc catchup_psync_reply {level replid offset advertise} {
    set rd [valkey_deferring_client $level]
    if {$advertise} {
        $rd replconf capa catchup-redirect
        assert_equal OK [$rd read]
    }
    $rd psync $replid $offset
    set reply [$rd read]
    $rd close
    return $reply
}

set ::catchup_paused_processes {}

proc catchup_pause_process {pid} {
    exec kill -STOP $pid
    if {[lsearch -exact $::catchup_paused_processes $pid] == -1} {
        lappend ::catchup_paused_processes $pid
    }
}

proc catchup_resume_process {pid} {
    catch {exec kill -CONT $pid}
    set index [lsearch -exact $::catchup_paused_processes $pid]
    if {$index != -1} {
        set ::catchup_paused_processes [lreplace $::catchup_paused_processes $index $index]
    }
}

proc catchup_resume_all {} {
    foreach pid $::catchup_paused_processes { catchup_resume_process $pid }
}

proc catchup_test {name code} {
    try {
        uplevel 1 [list test $name $code]
    } finally {
        catchup_resume_all
    }
}

proc catchup_disconnect_replica {primary replica_pid} {
    set ids {}
    foreach line [split [$primary client list type replica] "\n"] {
        if {[regexp {id=([0-9]+)} $line -> id]} { lappend ids $id }
    }
    if {[llength $ids] != 2} { fail "Expected sibling and target replication links" }
    catchup_pause_process $replica_pid
    try {
        $primary client kill id [lindex $ids 1]
        wait_for_condition 100 50 {
            [status $primary connected_slaves] == 1
        } else {
            fail "Target replica link was not disconnected"
        }
    } on error {message options} {
        catchup_resume_process $replica_pid
        return -options $options $message
    }
}

start_server {tags {repl} overrides {save {}}} {
    set primary [srv 0 client]
    set primary_host [srv 0 host]
    set primary_port [srv 0 port]
    $primary config set repl-diskless-sync yes
    $primary config set repl-diskless-sync-delay 0
    $primary config set repl-backlog-size 16kb

    start_server {overrides {save {} repl-suffix-max-bytes 8388608}} {
        set sibling [srv 0 client]
        set sibling_host [srv 0 host]
        set sibling_port [srv 0 port]
        set sibling_pid [srv 0 pid]
        $sibling config set repl-backlog-size 4mb
        $sibling replicaof $primary_host $primary_port
        catchup_wait_for_replica $primary

        start_server {overrides {save {}}} {
            set replica [srv 0 client]
            set replica_pid [srv 0 pid]
            set replica_port [srv 0 port]
            $replica config set repl-backlog-size 4mb
            $replica replicaof $primary_host $primary_port
            wait_for_condition 100 50 {
                [status $primary connected_slaves] == 2
            } else {
                fail "Catch-up replica did not connect to the primary"
            }

            catchup_wait_for_replica_sync $primary $sibling
            catchup_wait_for_replica_sync $primary $replica

            catchup_test {Redirect transfers a bounded sibling range then resumes from the primary} {
                # Both replicas start this test at the same fully synchronized baseline.
                set baseline [status $primary master_repl_offset]
                assert_equal $baseline [status $sibling master_repl_offset]
                assert_equal $baseline [status $replica master_repl_offset]
                set replid [status $primary master_replid]
                set start [expr {$baseline + 1}]

                # The sibling must receive the missing bytes as a stream after its RDB.
                catchup_disconnect_replica $primary $replica_pid
                for {set i 0} {$i < 1200} {incr i} {
                    $primary set catchup:$i [string repeat x 200]
                }
                catchup_wait_for_sibling_offset $primary $sibling
                assert_equal 1 [$primary wait 1 10000]
                catchup_wait_for_sibling_advertisement $primary $sibling $sibling_port
                wait_for_condition 200 50 {
                    [status $primary repl_backlog_first_byte_offset] > $start &&
                    [status $sibling master_link_status] eq "up" &&
                    [status $sibling repl_backlog_first_byte_offset] <= $start &&
                    ([status $sibling repl_backlog_first_byte_offset] +
                     [status $sibling repl_backlog_histlen]) > $start
                } else {
                    fail "Primary evicted the target offset or sibling did not retain it"
                }

                set reply [catchup_psync_reply -2 $replid $start 1]
                assert_match {REDIRECT *} $reply
                assert {[regexp {^REDIRECT ([^ ]+) ([^ ]+) ([0-9]+) ([0-9]+)} $reply -> gotid peer range_start range_end]}
                assert_equal $replid $gotid
                assert_match "*:$sibling_port" $peer
                assert_equal $start $range_start
                assert {$range_end > $range_start}
                assert {$range_end <= [expr {[status $primary master_repl_offset] + 1}]}

                # FULL could also contain these keys, so require primary PSYNC resumption.
                set replica_loglines [count_log_lines 0]
                catchup_resume_process $replica_pid
                wait_for_condition 200 50 {
                    [$replica get catchup:1199] eq [string repeat x 200]
                } else {
                    fail "Replica did not apply the gap from the sibling"
                }
                set resumed [wait_for_log_messages 0 {"*Successful partial resynchronization with primary.*"} $replica_loglines 100 50]
                if {$resumed eq ""} { fail "Replica did not PSYNC-resume with the original primary after the peer range" }
                for {set i 1200} {$i < 1600} {incr i} {
                    $primary set catchup:$i [string repeat y 200]
                }
                catchup_wait_for_sibling_offset $primary $sibling
                wait_for_condition 200 50 {
                    [$replica get catchup:1599] eq [string repeat y 200]
                } else {
                    fail "Replica did not resume from the original primary"
                }
                assert {[string match "*master_host:$primary_host*" [$replica info replication]]}
                assert {[string match "*master_port:$primary_port*" [$replica info replication]]}
            }

            catchup_test {Peer failure retries from the last applied offset} {
                $replica config set repl-timeout 2
                catchup_disconnect_replica $primary $replica_pid
                for {set i 1600} {$i < 2000} {incr i} {
                    $primary set catchup:$i [string repeat z 200]
                }
                catchup_wait_for_sibling_offset $primary $sibling
                catchup_wait_for_sibling_advertisement $primary $sibling $sibling_port
                set loglines [count_log_lines 0]
                catchup_pause_process $sibling_pid
                catchup_resume_process $replica_pid
                set res [wait_for_log_messages 0 {"*Peer catch-up failed; retrying from offset*"} $loglines 100 50]
                if {$res eq ""} { fail "Peer failure did not trigger a range retry" }
                catchup_resume_process $sibling_pid
                wait_for_condition 200 50 {
                    [$replica get catchup:1999] eq [string repeat z 200]
                } else {
                    fail "Replica did not resume the range from its last applied offset"
                }
                set resumed [wait_for_log_messages 0 {"*Successful partial resynchronization with primary.*"} [lindex $res 1] 100 50]
                if {$resumed eq ""} { fail "Replica did not PSYNC-resume with the original primary after retry" }
            }

            catchup_test {Second peer failure falls back to FULL} {
                catchup_disconnect_replica $primary $replica_pid
                for {set i 2000} {$i < 2400} {incr i} {
                    $primary set catchup:$i [string repeat q 200]
                }
                catchup_wait_for_sibling_offset $primary $sibling
                catchup_wait_for_sibling_advertisement $primary $sibling $sibling_port
                set full_before [status $primary sync_full]
                set loglines [count_log_lines 0]
                catchup_pause_process $sibling_pid
                catchup_resume_process $replica_pid
                set res [wait_for_log_messages 0 {"*Peer catch-up failed twice; falling back to full resynchronization*"} $loglines 200 50]
                if {$res eq ""} { fail "Second peer failure did not force FULL" }
                catchup_resume_process $sibling_pid
                wait_for_condition 200 50 {
                    [status $primary sync_full] > $full_before &&
                    [$replica get catchup:2399] eq [string repeat q 200]
                } else {
                    fail "Replica did not complete the FULL fallback"
                }
            }

            catchup_test {A replica without the capability does not receive REDIRECT} {
                set replid [status $primary master_replid]
                set old_offset [expr {[status $primary repl_backlog_first_byte_offset] - 1}]
                set reply [catchup_psync_reply -2 $replid $old_offset 0]
                assert_match {FULLRESYNC *} $reply
            }

            catchup_test {A mismatched replication ID never receives REDIRECT} {
                set reply [catchup_psync_reply -2 [string repeat 0 40] -1 1]
                assert_match {FULLRESYNC *} $reply
            }

            catchup_test {A sibling rejects an invalid advertised range request} {
                set rd [valkey_deferring_client -1]
                $rd replconf capa catchup-redirect
                assert_equal OK [$rd read]
                $rd replconf catchup-range "[string repeat 0 40],0,1"
                assert_equal 1 [catch {$rd read} reply]
                assert_match {*Catch-up range unavailable*} $reply
                $rd close
            }

            catchup_test {Writable sibling advertisement is rejected} {
                $sibling config set replica-read-only no
                after 1500
                set replid [status $primary master_replid]
                set old_offset [expr {[status $primary repl_backlog_first_byte_offset] - 1}]
                set reply [catchup_psync_reply -2 $replid $old_offset 1]
                assert_match {FULLRESYNC *} $reply
                $sibling config set replica-read-only yes
            }

            catchup_test {Stale sibling range advertisements are rejected} {
                catchup_pause_process $sibling_pid
                after 3500
                set replid [status $primary master_replid]
                set old_offset [expr {[status $primary repl_backlog_first_byte_offset] - 1}]
                set reply [catchup_psync_reply -2 $replid $old_offset 1]
                assert_match {FULLRESYNC *} $reply
                catchup_resume_process $sibling_pid
            }

            start_server {overrides {save {}}} {
                set hold_replica [srv 0 client]
                $hold_replica replicaof $sibling_host $sibling_port
                catchup_wait_for_replica_sync $sibling $hold_replica

                catchup_test {Disk-backed sibling range transfers then resumes from the original primary} {
                    # A disconnected child gives the sibling a P1 hold, so P2 spills its trimmed ring bytes.
                    set baseline [status $primary master_repl_offset]
                    assert_equal $baseline [status $sibling master_repl_offset]
                    assert_equal $baseline [status $replica master_repl_offset]
                    set replid [status $primary master_replid]
                    set start [expr {$baseline + 1}]
                    $hold_replica replicaof no one
                    wait_for_condition 100 50 {
                        [status $sibling connected_slaves] == 0
                    } else {
                        fail "Sibling did not record the downstream hold"
                    }

                    # Keep the child's hold while forcing the sibling's ring to trim.
                    $sibling config set repl-backlog-size 65536
                    catchup_disconnect_replica $primary $replica_pid
                    for {set i 0} {$i < 5000} {incr i} {
                        $primary set diskcatchup:$i [string repeat d 1000]
                    }
                    catchup_wait_for_sibling_offset $primary $sibling
                    assert_equal 1 [$primary wait 1 10000]
                    catchup_wait_for_sibling_advertisement $primary $sibling $sibling_port
                    wait_for_condition 200 50 {
                        [status $primary repl_backlog_first_byte_offset] > $start &&
                        [status $sibling repl_backlog_first_byte_offset] > $start
                    } else {
                        fail "Primary and sibling did not trim the requested range from memory"
                    }

                    set reply [catchup_psync_reply -3 $replid $start 1]
                    assert_match {REDIRECT *} $reply
                    assert {[regexp {^REDIRECT ([^ ]+) ([^ ]+) ([0-9]+) ([0-9]+)} $reply -> gotid peer range_start range_end]}
                    assert_equal $replid $gotid
                    assert_match "*:$sibling_port" $peer
                    assert_equal $start $range_start
                    assert {$range_end > $range_start}
                    assert {$start < [status $sibling repl_backlog_first_byte_offset]}

                    set full_before [status $primary sync_full]
                    set replica_loglines [count_log_lines -1]
                    catchup_resume_process $replica_pid
                    wait_for_condition 300 50 {
                        [$replica get diskcatchup:4999] eq [string repeat d 1000]
                    } else {
                        fail "Replica did not apply the suffix-backed peer range"
                    }
                    assert_equal $full_before [status $primary sync_full]
                    set resumed [wait_for_log_messages -1 {"*Successful partial resynchronization with primary.*"} $replica_loglines 100 50]
                    if {$resumed eq ""} { fail "Replica did not PSYNC-resume with the original primary after the disk-backed peer range" }
                    assert {[string match "*master_host:$primary_host*" [$replica info replication]]}
                    assert {[string match "*master_port:$primary_port*" [$replica info replication]]}
                }
            }

            catchup_test {DISK catch-up remains available when redirect is not selected} {
                skip "Requires Person 2 disk suffix implementation, not present in this checkout"
            }

            catchup_test {Catch-up transfer rate limits preserve live replication latency} {
                skip "Requires Person 4 shared-read and bandwidth limiting implementation"
            }
        }
    }
}

set catchup_old_singledb $::singledb
set ::singledb 1
try {
    start_server {tags {repl} overrides {cluster-enabled yes save {}}} {
        catchup_test {Cluster mode never redirects a PSYNC request} {
            set cluster_primary [srv 0 client]
            set replid [status $cluster_primary master_replid]
            set old_offset [expr {[status $cluster_primary master_repl_offset] + 1}]
            set reply [catchup_psync_reply 0 $replid $old_offset 1]
            assert_match {FULLRESYNC *} $reply
        }
    }
} finally {
    set ::singledb $catchup_old_singledb
}
