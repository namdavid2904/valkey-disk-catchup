#!/bin/sh
# Catch-up benchmarks. See README.md in this folder.
#   bench.sh gap <gap-mb> [replicas]   disconnect replicas, write <gap-mb> MiB of values, time the reconnect
#   bench.sh steady [requests]         primary write throughput and latency with replicas attached
set -eu

: "${VALKEY_SRC:?set VALKEY_SRC to the src folder with valkey-server, valkey-cli and valkey-benchmark}"
PORT=${BASE_PORT:-21600}
DATASET_MB=${DATASET_MB:-256}
BACKLOG=${BACKLOG:-10mb}
VALUE=${VALUE:-1024}
PRIMARY_ARGS=${PRIMARY_ARGS:-}
RPS=${RPS:-0}
INSYNC=${INSYNC:-0}
WAIT_S=${WAIT_S:-300}
here=$(dirname "$0")

work=$(mktemp -d)
pids=""
servers=""
# Resumes and stops every server and helper this run started, and removes the temp folder.
cleanup() {
    for p in $pids; do kill -CONT "$p" 2>/dev/null || true; done
    for p in $pids; do kill "$p" 2>/dev/null || true; done
    wait 2>/dev/null || true
    rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

cli() { port=$1; shift; "$VALKEY_SRC/valkey-cli" -p "$port" "$@"; }
# info <port> <section> <field>: the field's value, or nothing if this build has no such field.
info() { cli "$1" info "$2" | tr -d '\r' | awk -F: -v k="$3" '$1 == k { print $2 }'; }
# Milliseconds from the primary's TIME: date +%N is GNU only.
now_ms() { cli "$PORT" time | { read -r s && read -r us && echo $((s * 1000 + us / 1000)); }; }
# True if a server answers PING on the port.
up() { cli "$1" ping >/dev/null 2>&1; }

# Fails the run if a server it started has exited, with the end of that server's log.
check_servers() {
    for sv in $servers; do
        kill -0 "${sv#*:}" 2>/dev/null && continue
        echo "bench.sh: valkey-server on port ${sv%:*} exited" >&2
        if [ -s "$work/${sv%:*}/log" ]; then
            tail -n 5 "$work/${sv%:*}/log" >&2
            kept=$(mktemp)
            cp "$work/${sv%:*}/log" "$kept"
            echo "bench.sh: its log is kept at $kept" >&2
        fi
        exit 1
    done
}

# wait_for <what> <command...>: retries the command, and fails the run when a server has exited or after more
# than WAIT_S seconds. The clock reads whole seconds, so the wait runs until the reading passes start + WAIT_S,
# not until it reaches it.
wait_for() {
    what=$1; shift
    end=$(($(date +%s) + WAIT_S))
    until "$@"; do
        check_servers
        if [ "$(date +%s)" -gt "$end" ]; then
            echo "bench.sh: gave up after ${WAIT_S}s waiting for $what" >&2
            exit 1
        fi
        sleep 0.05
    done
}

# forget <pid>: takes a finished process off the cleanup list, so cleanup never signals a reused pid.
forget() {
    keep=""
    for fp in $pids; do [ "$fp" = "$1" ] || keep="$keep $fp"; done
    pids=$keep
}

# Runs a long command in the background and waits, so INT and TERM are handled while it runs.
run() {
    "$@" &
    job=$!
    pids="$pids $job"
    rc=0
    wait "$job" || { rc=$?; sleep 0.2; }
    check_servers
    [ "$rc" = 0 ] || exit "$rc"
    forget "$job"
}

# start <port> [server args]: starts a server there and returns once it answers, or fails the run
# if something already answered on that port or the server exits. Sets last to its pid.
start() {
    port=$1; shift
    if up "$port"; then
        echo "bench.sh: something already answers on port $port; set BASE_PORT to a free range" >&2
        exit 1
    fi
    mkdir -p "$work/$port"
    "$VALKEY_SRC/valkey-server" --port "$port" --dir "$work/$port" --save '' --appendonly no \
        --enable-debug-command yes --logfile "$work/$port/log" "$@" &
    pids="$pids $!"
    last=$!
    servers="$servers $port:$last"
    wait_for "valkey-server on port $port" up "$port"
}

# Replica caught up: link up and it has applied the primary's stream up to $2 (default: now).
synced() {
    want=${2:-$(info "$PORT" replication master_repl_offset)}
    [ "$(info "$1" replication master_link_status)" = up ] &&
        [ "$(info "$1" replication slave_repl_offset)" -ge "$want" ]
}

# The primary has an ACK of its current offset from at least $1 replicas. A disk catch-up build answers
# DISK only to a replica that has acked, so cutting one off before its first ACK measures a full sync.
acked() {
    want=$(info "$PORT" replication master_repl_offset)
    [ "$(cli "$PORT" info replication | tr -d '\r' | grep -c "offset=$want,")" -ge "$1" ]
}

# 1 if every replica's DEBUG DIGEST matches the primary's, else 0.
digests_match() {
    d=$(cli "$PORT" debug digest)
    i=1
    while [ "$i" -le "$1" ]; do
        [ "$(cli $((PORT + i)) debug digest)" = "$d" ] || { echo 0; return; }
        i=$((i + 1))
    done
    echo 1
}

# setup <replicas>: a primary loaded with DATASET_MB of data and that many replicas, all in sync.
setup() {
    n=$1
    # shellcheck disable=SC2086
    start "$PORT" --repl-backlog-size "$BACKLOG" $PRIMARY_ARGS
    replica_pids=""
    run "$VALKEY_SRC/valkey-cli" -p "$PORT" debug populate $((DATASET_MB * 1024 * 1024 / VALUE)) key "$VALUE" >/dev/null
    i=1
    while [ "$i" -le "$n" ]; do
        start $((PORT + i)) --replicaof 127.0.0.1 "$PORT"
        replica_pids="$replica_pids $last"
        i=$((i + 1))
    done
    i=1
    while [ "$i" -le "$n" ]; do
        wait_for "replica on port $((PORT + i)) to finish its first sync" synced $((PORT + i))
        i=$((i + 1))
    done
}

# gap <gap-mb> [replicas]: prints one CSV row for replicas that miss gap-mb MiB of writes (README).
gap() {
    gap_mb=$1 n=${2:-1}
    setup "$n"
    wait_for "$n replica(s) to acknowledge the primary's offset" acked "$n"
    for p in $replica_pids; do kill -STOP "$p"; done
    cli "$PORT" client kill type replica >/dev/null
    if [ "$INSYNC" = 1 ]; then
        start $((PORT + n + 1)) --replicaof 127.0.0.1 "$PORT"
        wait_for "in-sync replica on port $((PORT + n + 1))" synced $((PORT + n + 1))
    fi
    off0=$(info "$PORT" replication master_repl_offset)
    a0=$(now_ms)
    run "$VALKEY_SRC/valkey-benchmark" -p "$PORT" -q -t set -d "$VALUE" -r 1000000 --rps "$RPS" \
        -n $((gap_mb * 1024 * 1024 / VALUE)) >/dev/null
    away_ms=$(($(now_ms) - a0))
    target=$(info "$PORT" replication master_repl_offset)
    gap_bytes=$((target - off0))
    full0=$(info "$PORT" stats sync_full)
    part0=$(info "$PORT" stats sync_partial_ok)
    out0=$(info "$PORT" stats total_net_repl_output_bytes)
    disk0=$(info "$PORT" replication catchup_disk_bytes_read)
    sent0=$(info "$PORT" replication catchup_bytes_sent)
    if [ "$INSYNC" = 1 ]; then
        python3 "$here/insync_probe.py" "$PORT" "$work/probe.ready" >"$work/probe" &
        probe=$!
        pids="$pids $probe"
        wait_for "insync_probe.py to connect" test -e "$work/probe.ready"
    fi
    t0=$(now_ms)
    for p in $replica_pids; do kill -CONT "$p"; done
    i=1
    while [ "$i" -le "$n" ]; do
        wait_for "replica on port $((PORT + i)) to reach offset $target" synced $((PORT + i)) "$target"
        i=$((i + 1))
    done
    t1=$(now_ms)
    insync=,,
    if [ "$INSYNC" = 1 ]; then
        kill "$probe"
        wait "$probe" || true
        forget "$probe"
        insync=$(cat "$work/probe")
    fi
    disk1=$(info "$PORT" replication catchup_disk_bytes_read)
    sent1=$(info "$PORT" replication catchup_bytes_sent)
    # A disk catch-up sends the gap before the client is a replica, so total_net_repl_output_bytes misses it.
    out=$(($(info "$PORT" stats total_net_repl_output_bytes) - out0 + ${sent1:-0} - ${sent0:-0}))
    stats="$(($(info "$PORT" stats sync_full) - full0)),$(($(info "$PORT" stats sync_partial_ok) - part0)),$out"
    i=1
    while [ "$i" -le "$n" ]; do
        wait_for "replica on port $((PORT + i)) to catch up after recovery" synced $((PORT + i))
        i=$((i + 1))
    done
    echo "gap_bytes,replicas,backlog,dataset_mb,rps,away_ms,full_syncs,partial_syncs,repl_out_bytes,disk_bytes_read,recovery_ms,digest_match,insync_p50_ms,insync_p99_ms,insync_max_ms"
    echo "$gap_bytes,$n,$BACKLOG,$DATASET_MB,$RPS,$away_ms,$stats,${disk1:+$((disk1 - ${disk0:-0}))},$((t1 - t0)),$(digests_match "$n"),$insync"
}

# steady [requests]: SET throughput and latency on the primary with REPLICAS replicas attached.
steady() {
    requests=${1:-1000000}
    setup "${REPLICAS:-2}"
    echo "used_memory=$(info "$PORT" memory used_memory) repl_backlog_size=$(info "$PORT" replication repl_backlog_size)"
    run "$VALKEY_SRC/valkey-benchmark" -p "$PORT" -t set -d "$VALUE" -r 1000000 -n "$requests" -c 50 --csv
    echo "catchup_disk_bytes_read=$(info "$PORT" replication catchup_disk_bytes_read)"
}

usage="usage: bench.sh gap <gap-mb> [replicas] | steady [requests]"
cmd=${1:?$usage}
shift
case "$cmd" in
    gap | steady) "$cmd" "$@" ;;
    *)
        echo "$usage" >&2
        exit 2
        ;;
esac
