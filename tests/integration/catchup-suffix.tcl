# Disk catch-up: suffix spill + DISK Serve.
#
# With repl-suffix-max-bytes > 0, a reconnecting replica whose offset was
# trimmed from the in-memory backlog can be answered from the on-disk suffix
# (DISK) instead of a full sync. Default max-bytes 0 stays stock (FULL).

proc replica_ack_offset {primary} {
    if {[regexp {slave0:[^\r\n]*offset=([0-9]+)} [$primary info replication] -> off]} {
        return $off
    }
    return 0
}

proc wait_replica_acked {primary} {
    $primary incr catchup-suffix-counter
    wait_for_condition 50 100 {
        [replica_ack_offset $primary] > 0 &&
        [replica_ack_offset $primary] == [status $primary master_repl_offset]
    } else {
        fail "Replica did not acknowledge the primary offset"
    }
}

proc disconnect_paused_replica {primary replica_pid} {
    pause_process $replica_pid
    $primary client kill type replica
    wait_for_condition 50 100 {
        [status $primary connected_slaves] == 0
    } else {
        fail "Replica link was not dropped"
    }
}

proc suffix_dat_files {dir} {
    glob -nocomplain [file join $dir repl-suffix suffix-*.dat]
}

proc write_past_backlog {primary} {
    set val [string repeat x 100]
    for {set i 0} {$i < 3000} {incr i} { $primary set gap$i $val }
}

# Drop holds for replicas that are already gone. There is no DEBUG clear; the
# product path is catchup-hold-ttl expiry via replicationCron.
proc expire_orphan_holds {primary} {
    set ttl [lindex [$primary config get catchup-hold-ttl] 1]
    $primary config set catchup-hold-ttl 1
    wait_for_condition 50 100 {
        [status $primary catchup_holds] == 0
    } else {
        fail "Orphan catch-up holds did not expire"
    }
    $primary config set catchup-hold-ttl $ttl
}

# After a failed mid-flight test the real replica may still be paused and a
# deferred client may still sit in the replica list — reset before the next case.
proc recover_replica {primary replica replica_pid primary_host primary_port} {
    catch {resume_process $replica_pid}
    catch {$primary client kill type replica}
    catch {$replica replicaof no one}
    $replica replicaof $primary_host $primary_port
    wait_replica_online $primary
    wait_replica_acked $primary
    # Failure paths / prior cases must not leak holds into the next assert.
    if {[status $primary catchup_holds] > 0} {
        expire_orphan_holds $primary
    }
}

# Spill past Serve's 1 MiB high-water (plus typical TCP window) so an unread
# deferred client cannot absorb the whole gap into kernel buffers and finish
# Serve before the test asserts.
proc write_past_backlog_stall_serve {primary} {
    set val [string repeat x 512]
    for {set i 0} {$i < 16000} {incr i} { $primary set gap$i $val }
}

# Pause the online replica, spill a large gap past the held offset, then PSYNC
# from a deferred client that does not read. Wait for backlog trim (not just
# leftover suffix files) or CONTINUE is MEMORY. Raise the cap so Cap does not
# shrink the stall gap away before Serve enrolls.
proc start_deferred_disk_serve {primary replica_pid replica_port primary_dir} {
    set ack [replica_ack_offset $primary]
    $primary config set repl-suffix-max-bytes 16777216
    disconnect_paused_replica $primary $replica_pid
    write_past_backlog_stall_serve $primary
    wait_for_condition 200 100 {
        [status $primary repl_backlog_first_byte_offset] > [expr {$ack + 1}] &&
        [llength [suffix_dat_files $primary_dir]] >= 1 &&
        [status $primary repl_suffix_length] > 1048576
    } else {
        fail "Backlog did not trim / spill a stall-sized gap before deferred DISK Serve"
    }

    set rd [valkey_deferring_client -1]
    $rd replconf listening-port $replica_port
    assert_equal OK [$rd read]
    $rd psync [status $primary master_replid] [expr {$ack + 1}]
    assert_match {CONTINUE*} [$rd read]
    wait_for_condition 100 100 {
        [status $primary repl_suffix_serve] >= 1
    } else {
        catch {$rd close}
        fail "DISK Serve did not start"
    }
    return $rd
}

# --- Feature off (stock): no spill, trimmed reconnect is FULL ---------------

start_server {tags {"repl"} overrides {save {}}} {
    set primary [srv 0 client]
    set primary_host [srv 0 host]
    set primary_port [srv 0 port]
    set primary_dir [lindex [$primary config get dir] 1]
    $primary config set repl-diskless-sync yes
    $primary config set repl-diskless-sync-delay 0

    start_server {overrides {save {}}} {
        set replica [srv 0 client]
        set replica_pid [srv 0 pid]

        $replica replicaof $primary_host $primary_port
        wait_replica_online $primary
        wait_replica_acked $primary

        test {Suffix disabled: no disconnect means no spill files} {
            for {set i 0} {$i < 100} {incr i} { $primary set k$i v$i }
            wait_replica_acked $primary
            assert_equal 0 [status $primary catchup_holds]
            assert_equal {} [suffix_dat_files $primary_dir]
        }

        test {Suffix disabled: trimmed reconnect is FULL} {
            $primary config set repl-backlog-size 16384
            wait_replica_acked $primary
            set full_before [status $primary sync_full]

            disconnect_paused_replica $primary $replica_pid
            write_past_backlog $primary
            assert_equal {} [suffix_dat_files $primary_dir]

            resume_process $replica_pid
            wait_for_condition 100 100 {
                [status $primary sync_full] == $full_before + 1
            } else {
                fail "Replica did not fully resync with suffix disabled"
            }
            wait_replica_online $primary
            $primary config set repl-backlog-size 10mb
        }
    }
}

# --- Feature on: spill + DISK Serve ----------------------------------------

start_server {tags {"repl"} overrides {save {} repl-suffix-max-bytes 1048576 repl-backlog-size 16384}} {
    set primary [srv 0 client]
    set primary_host [srv 0 host]
    set primary_port [srv 0 port]
    set primary_dir [lindex [$primary config get dir] 1]
    $primary config set repl-diskless-sync yes
    $primary config set repl-diskless-sync-delay 0

    start_server {overrides {save {}}} {
        set replica [srv 0 client]
        set replica_pid [srv 0 pid]
        set replica_port [srv 0 port]

        $replica replicaof $primary_host $primary_port
        wait_replica_online $primary
        wait_replica_acked $primary

        test {No disconnect: holds empty and no suffix spill} {
            for {set i 0} {$i < 200} {incr i} { $primary set nd$i v$i }
            wait_replica_acked $primary
            assert_equal 0 [status $primary catchup_holds]
            assert_equal {} [suffix_dat_files $primary_dir]
            assert_equal 0 [status $primary repl_suffix_serve]
            assert_equal 0 [status $primary repl_suffix_broken]
        }

        test {Hold + spill + DISK reconnect matches digest} {
            wait_replica_acked $primary
            set partial_before [status $primary sync_partial_ok]
            set full_before [status $primary sync_full]
            set ack [replica_ack_offset $primary]

            disconnect_paused_replica $primary $replica_pid
            assert_equal 1 [status $primary catchup_holds]

            write_past_backlog $primary
            wait_for_condition 50 100 {
                [status $primary repl_backlog_first_byte_offset] > [expr {$ack + 1}] &&
                [llength [suffix_dat_files $primary_dir]] >= 1 &&
                [status $primary repl_suffix_length] > 0
            } else {
                fail "Suffix did not spill past the held offset"
            }
            assert_equal 1 [status $primary catchup_holds]

            set digest_before [$primary debug digest]
            resume_process $replica_pid
            wait_for_condition 200 100 {
                [status $primary sync_partial_ok] >= $partial_before + 1 &&
                [status $primary connected_slaves] == 1
            } else {
                fail "Replica did not DISK partially resync"
            }
            assert_equal $full_before [status $primary sync_full]
            wait_replica_online $primary
            wait_for_ofs_sync $primary $replica
            assert_equal $digest_before [$replica debug digest]
            assert_equal 0 [status $primary catchup_holds]
            assert_equal 0 [status $primary repl_suffix_serve]
        }

        test {Early reconnect after hold expiry is FULL} {
            wait_replica_acked $primary
            $primary config set catchup-hold-ttl 1
            set full_before [status $primary sync_full]

            disconnect_paused_replica $primary $replica_pid
            assert_equal 1 [status $primary catchup_holds]
            wait_for_condition 50 100 {
                [status $primary catchup_holds] == 0
            } else {
                fail "Hold did not expire"
            }
            write_past_backlog $primary

            resume_process $replica_pid
            wait_for_condition 100 100 {
                [status $primary sync_full] == $full_before + 1
            } else {
                fail "Replica did not FULL after hold expiry"
            }
            wait_replica_online $primary
            $primary config set catchup-hold-ttl 3600
        }

        test {DISK Serve with writes during catch-up matches digest} {
            wait_replica_acked $primary
            set full_before [status $primary sync_full]
            set ack [replica_ack_offset $primary]

            disconnect_paused_replica $primary $replica_pid
            write_past_backlog $primary
            wait_for_condition 50 100 {
                [llength [suffix_dat_files $primary_dir]] >= 1
            } else {
                fail "Suffix did not spill before live-write Serve"
            }

            resume_process $replica_pid
            # Keep writing while the replica catches up (exercises spill-wait).
            for {set i 0} {$i < 500} {incr i} {
                $primary set live$i [string repeat y 50]
            }
            wait_for_condition 200 100 {
                [status $primary connected_slaves] == 1 &&
                [status $primary sync_full] == $full_before
            } else {
                fail "DISK Serve with live writes did not complete without FULL"
            }
            wait_replica_online $primary
            wait_for_ofs_sync $primary $replica
            assert_equal [$primary debug digest] [$replica debug digest]
        }

        test {Two replicas reconnect concurrently from disk} {
            start_server {overrides {save {}}} {
                set replica2 [srv 0 client]
                set replica2_pid [srv 0 pid]
                $replica2 replicaof $primary_host $primary_port
                wait_for_condition 50 100 {
                    [status $primary connected_slaves] == 2
                } else {
                    fail "Second replica did not come online"
                }
                wait_for_ofs_sync $primary $replica2

                set partial_before [status $primary sync_partial_ok]
                set full_before [status $primary sync_full]

                pause_process $replica_pid
                pause_process $replica2_pid
                $primary client kill type replica
                wait_for_condition 50 100 {
                    [status $primary connected_slaves] == 0
                } else {
                    fail "Replicas were not dropped"
                }
                assert_equal 2 [status $primary catchup_holds]

                write_past_backlog $primary
                wait_for_condition 50 100 {
                    [llength [suffix_dat_files $primary_dir]] >= 1
                } else {
                    fail "Suffix did not spill for concurrent case"
                }

                resume_process $replica_pid
                resume_process $replica2_pid
                wait_for_condition 200 100 {
                    [status $primary connected_slaves] == 2
                } else {
                    fail "Both replicas did not reconnect from disk"
                }
                assert {[status $primary sync_partial_ok] >= $partial_before + 2}
                assert_equal $full_before [status $primary sync_full]
                wait_for_ofs_sync $primary $replica
                wait_for_ofs_sync $primary $replica2
                assert_equal [$primary debug digest] [$replica debug digest]
                assert_equal [$primary debug digest] [$replica2 debug digest]

                # Tear-down of this nested server disconnects replica2 and would
                # leave a hold that poisons later "hold count" checks. Detach and
                # expire that hold before leaving so the shared primary is clean.
                $replica2 replicaof no one
                wait_for_condition 50 100 {
                    [status $primary connected_slaves] == 1
                } else {
                    fail "Second replica did not detach from primary"
                }
                expire_orphan_holds $primary
                assert_equal 0 [status $primary catchup_holds]
            }
        }

        test {Mid-Serve disconnect keeps hold for a later DISK retry} {
            recover_replica $primary $replica $replica_pid $primary_host $primary_port
            assert_equal 0 [status $primary catchup_holds]
            set partial_before [status $primary sync_partial_ok]
            set full_before [status $primary sync_full]
            set rd {}

            try {
                set rd [start_deferred_disk_serve $primary $replica_pid $replica_port $primary_dir]
                # Unread deferred client keeps Serve enrolled through this assert.
                assert {[status $primary repl_suffix_serve] >= 1}
                set holds_during_serve [status $primary catchup_holds]
                assert {$holds_during_serve >= 1}
                $rd close
                set rd {}
                wait_for_condition 50 100 {
                    [status $primary repl_suffix_serve] == 0
                } else {
                    fail "Serve did not end after client close"
                }
                # Property under test: closing the Serve client keeps the hold
                # (DisconnectAll / OnClientFree must not remove it).
                assert_equal $holds_during_serve [status $primary catchup_holds]

                resume_process $replica_pid
                wait_for_condition 200 100 {
                    [status $primary sync_partial_ok] >= $partial_before + 1 &&
                    [status $primary connected_slaves] == 1
                } else {
                    fail "Replica did not DISK retry after mid-Serve disconnect"
                }
                assert_equal $full_before [status $primary sync_full]
                wait_replica_online $primary
            } finally {
                catch {$rd close}
                catch {resume_process $replica_pid}
            }
        }

        test {Shrink max-bytes during Serve respects pin} {
            recover_replica $primary $replica $replica_pid $primary_host $primary_port
            set rd {}
            try {
                set rd [start_deferred_disk_serve $primary $replica_pid $replica_port $primary_dir]
                set len_before [status $primary repl_suffix_length]
                set base_before [status $primary repl_suffix_base_offset]
                set full_before [status $primary sync_full]
                set backlog_before [status $primary repl_backlog_first_byte_offset]

                $primary config set repl-suffix-max-bytes 1024
                # Pin keeps Serve readable; Cap may reclaim past a soft hold.
                assert {[status $primary repl_suffix_serve] >= 1}
                assert {[status $primary repl_suffix_base_offset] >= $base_before}
                assert {[status $primary repl_suffix_length] > 0}
                assert {[status $primary repl_suffix_length] <= $len_before}

                # Force trim while Serve is still active (pin-driven spill path).
                write_past_backlog $primary
                assert {[status $primary repl_backlog_first_byte_offset] > $backlog_before}
                assert {[status $primary repl_suffix_serve] >= 1}

                # Drain; Cap starvation may FULL (best-effort). Do not require DISK.
                set fd [$rd channel]
                fconfigure $fd -blocking 0
                set tries 200
                set i 0
                while {$tries > 0} {
                    catch {read $fd}
                    $primary set shrinklive$i [string repeat z 64]
                    incr i
                    if {[status $primary repl_suffix_serve] == 0} break
                    after 50
                    incr tries -1
                }
                if {$tries == 0} {
                    fail "Serve did not end after shrink + trim"
                }
                fconfigure $fd -blocking 1

                # Best-effort: Cap starvation may abort Serve without ONLINE.
                # When handoff did succeed, Cap must still meet max-bytes.
                if {[status $primary connected_slaves] >= 1} {
                    assert_equal $full_before [status $primary sync_full]
                    assert {[status $primary repl_suffix_length] <= 1024}
                }

                $rd close
                set rd {}
                resume_process $replica_pid
                wait_replica_online $primary
                $primary config set repl-suffix-max-bytes 1048576
            } finally {
                catch {$rd close}
                catch {resume_process $replica_pid}
                catch {$primary config set repl-suffix-max-bytes 1048576}
            }
        }

        test {Replication ID change aborts in-flight Serve} {
            recover_replica $primary $replica $replica_pid $primary_host $primary_port
            set rd {}
            try {
                set rd [start_deferred_disk_serve $primary $replica_pid $replica_port $primary_dir]
                assert {[status $primary repl_suffix_serve] >= 1}

                $primary debug change-repl-id
                wait_for_condition 50 100 {
                    [status $primary repl_suffix_serve] == 0
                } else {
                    fail "Serve was not aborted on replication ID change"
                }
                catch {$rd close}
                set rd {}

                set full_before [status $primary sync_full]
                resume_process $replica_pid
                wait_for_condition 100 100 {
                    [status $primary sync_full] >= $full_before + 1
                } else {
                    fail "Replica did not FULL after primary ID change"
                }
                wait_replica_online $primary
            } finally {
                catch {$rd close}
                catch {resume_process $replica_pid}
            }
        }

        test {CONFIG SET max-bytes 0 drops suffix; later reconnect is FULL} {
            recover_replica $primary $replica $replica_pid $primary_host $primary_port
            try {
                set full_before [status $primary sync_full]

                disconnect_paused_replica $primary $replica_pid
                write_past_backlog $primary
                wait_for_condition 50 100 {
                    [status $primary repl_backlog_first_byte_offset] > 0 &&
                    [llength [suffix_dat_files $primary_dir]] >= 1
                } else {
                    fail "Suffix did not spill before disable"
                }

                $primary config set repl-suffix-max-bytes 0
                wait_for_condition 50 100 {
                    [suffix_dat_files $primary_dir] eq {}
                } else {
                    fail "Suffix files were not dropped on disable"
                }

                resume_process $replica_pid
                wait_for_condition 100 100 {
                    [status $primary sync_full] == $full_before + 1
                } else {
                    fail "Replica did not FULL after suffix disabled"
                }
                wait_replica_online $primary
                $primary config set repl-suffix-max-bytes 1048576
            } finally {
                catch {resume_process $replica_pid}
                catch {$primary config set repl-suffix-max-bytes 1048576}
            }
        }

        test {CONFIG SET max-bytes 0 aborts in-flight DISK Serve} {
            recover_replica $primary $replica $replica_pid $primary_host $primary_port
            set rd {}
            try {
                set full_before [status $primary sync_full]
                set rd [start_deferred_disk_serve $primary $replica_pid $replica_port $primary_dir]
                assert {[status $primary repl_suffix_serve] >= 1}

                $primary config set repl-suffix-max-bytes 0
                wait_for_condition 50 100 {
                    [status $primary repl_suffix_serve] == 0 &&
                    [suffix_dat_files $primary_dir] eq {}
                } else {
                    fail "In-flight DISK Serve was not aborted on disable"
                }
                catch {$rd close}
                set rd {}

                resume_process $replica_pid
                wait_for_condition 100 100 {
                    [status $primary sync_full] >= $full_before + 1
                } else {
                    fail "Replica did not FULL after in-flight Serve abort"
                }
                wait_replica_online $primary
                $primary config set repl-suffix-max-bytes 1048576
            } finally {
                catch {$rd close}
                catch {resume_process $replica_pid}
                catch {$primary config set repl-suffix-max-bytes 1048576}
            }
        }

        test {Dual-channel capa still allows DISK when not RDB-associated} {
            recover_replica $primary $replica $replica_pid $primary_host $primary_port
            try {
                $primary config set dual-channel-replication-enabled yes
                $replica config set dual-channel-replication-enabled yes
                set full_before [status $primary sync_full]
                set ack [replica_ack_offset $primary]

                disconnect_paused_replica $primary $replica_pid
                write_past_backlog $primary
                wait_for_condition 100 100 {
                    [status $primary repl_backlog_first_byte_offset] > [expr {$ack + 1}] &&
                    [llength [suffix_dat_files $primary_dir]] >= 1
                } else {
                    fail "Suffix did not spill for dual-channel capa test"
                }

                resume_process $replica_pid
                wait_for_condition 200 100 {
                    [status $primary connected_slaves] == 1 &&
                    [status $primary sync_full] == $full_before
                } else {
                    fail "Dual-channel-capable replica did not DISK without FULL"
                }
                wait_replica_online $primary
                wait_for_ofs_sync $primary $replica
                $primary config set dual-channel-replication-enabled no
                $replica config set dual-channel-replication-enabled no
            } finally {
                catch {resume_process $replica_pid}
                catch {$primary config set dual-channel-replication-enabled no}
                catch {$replica config set dual-channel-replication-enabled no}
            }
        }
    }
}

# --- Unclean restart drops suffix files → FULL -----------------------------

start_server {tags {"repl"} overrides {save {} repl-suffix-max-bytes 1048576 repl-backlog-size 16384}} {
    set primary [srv 0 client]
    set primary_host [srv 0 host]
    set primary_port [srv 0 port]
    set primary_dir [lindex [$primary config get dir] 1]
    set primary_pid [srv 0 pid]
    $primary config set repl-diskless-sync yes
    $primary config set repl-diskless-sync-delay 0

    start_server {overrides {save {}}} {
        set replica [srv 0 client]
        set replica_pid [srv 0 pid]

        $replica replicaof $primary_host $primary_port
        wait_replica_online $primary
        wait_replica_acked $primary

        test {Unclean primary restart unlinks suffix; reconnect is FULL} {
            wait_replica_acked $primary
            set ack [replica_ack_offset $primary]

            disconnect_paused_replica $primary $replica_pid
            write_past_backlog $primary
            wait_for_condition 50 100 {
                [llength [suffix_dat_files $primary_dir]] >= 1
            } else {
                fail "Suffix did not spill before unclean restart"
            }

            # SIGKILL skips clean-marker write → Init unlinks leftover files.
            exec kill -9 $primary_pid
            wait_for_condition 50 100 {
                [catch {exec kill -0 $primary_pid}] != 0
            } else {
                fail "Primary did not die after SIGKILL"
            }
            # Default reconnect rebuilds [srv -1 client] after the new PID is ready.
            restart_server -1 true false
            set primary [srv -1 client]
            set primary_pid [srv -1 pid]
            assert_equal {} [suffix_dat_files $primary_dir]

            set full_before [status $primary sync_full]
            resume_process $replica_pid
            wait_for_condition 100 100 {
                [status $primary sync_full] >= $full_before + 1
            } else {
                fail "Replica did not FULL after unclean suffix wipe"
            }
            wait_replica_online $primary
        }
    }
}

# --- Cap eviction while spill writes are in flight --------------------------

start_server {tags {"repl"} overrides {save {} repl-suffix-max-bytes 8388608 repl-backlog-size 1mb}} {
    set primary [srv 0 client]
    set primary_host [srv 0 host]
    set primary_port [srv 0 port]
    $primary config set repl-diskless-sync-delay 0

    start_server {overrides {save {}}} {
        set far [srv 0 client]
        set far_pid [srv 0 pid]
        start_server {overrides {save {}}} {
            set near [srv 0 client]
            set near_pid [srv 0 pid]

            $far replicaof $primary_host $primary_port
            $near replicaof $primary_host $primary_port
            wait_for_condition 100 100 {
                [status $primary connected_slaves] == 2
            } else {
                fail "Replicas did not connect"
            }

            test {Cap eviction under large writes keeps the bytes a nearer replica still needs} {
                # 256 KiB values trim several backlog blocks per command, so a
                # spill commit finds later chunks still on their way to the file.
                set big [string repeat x 262144]
                $primary set warm 1
                wait_for_ofs_sync $primary $far
                wait_replica_acked $primary

                # The far replica drops first; the near one reconnects from memory.
                pause_process $far_pid
                $primary client kill type replica
                wait_for_condition 100 100 {
                    [status $primary connected_slaves] == 1 && [status $primary catchup_holds] == 1
                } else {
                    fail "Only the far replica should be away"
                }
                for {set i 0} {$i < 24} {incr i} { $primary set far$i $big }
                wait_replica_acked $primary
                set near_off [status $primary master_repl_offset]

                disconnect_paused_replica $primary $near_pid
                assert_equal 2 [status $primary catchup_holds]
                for {set i 0} {$i < 24} {incr i} { $primary set near$i $big }
                wait_for_condition 100 100 {
                    [status $primary repl_suffix_base_offset] + [status $primary repl_suffix_length] ==
                    [status $primary repl_backlog_first_byte_offset]
                } else {
                    fail "The suffix file did not reach the backlog start"
                }

                # The cap reclaims past the far replica's offset, never the whole file.
                assert_equal 0 [status $primary repl_suffix_broken]
                assert {[status $primary repl_suffix_length] > 4 * 1024 * 1024}
                assert {[status $primary repl_suffix_base_offset] <= $near_off + 1}
                assert_equal 1 [status $primary catchup_holds]

                set full_before [status $primary sync_full]
                resume_process $near_pid
                wait_for_condition 200 100 {
                    [status $primary connected_slaves] == 1 && [status $primary repl_suffix_serve] == 0
                } else {
                    fail "The near replica did not catch up"
                }
                assert_equal $full_before [status $primary sync_full]
                wait_for_ofs_sync $primary $near
                assert_equal [$primary debug digest] [$near debug digest]
                resume_process $far_pid
            }
        }
    }
}
