#!/bin/sh
# demo_race.sh <bench_dir> <stock_src> <ours_src> [replicas] [gap_mb]: both builds take the same outage at the same time.
set -eu
bench=$1/bench.sh stock=$2 ours=$3 n=${4:-1} gap=${5:-50}
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
trap 'kill "$ps" "$po" 2>/dev/null; exit 130' INT TERM
printf '\033[1mSame outage on stock Valkey and on our build: %s MiB database, %s replica(s) away, %s MiB written meanwhile\033[0m\n' "${DATASET_MB:-256}" "$n" "$gap"
VALKEY_SRC=$stock BASE_PORT=21600 BACKLOG=10mb sh "$bench" gap "$gap" "$n" >"$out/stock" 2>"$out/stock.err" &
ps=$!
VALKEY_SRC=$ours BASE_PORT=23600 BACKLOG=10mb PRIMARY_ARGS="--repl-suffix-max-bytes 128mb" sh "$bench" gap "$gap" "$n" >"$out/ours" 2>"$out/ours.err" &
po=$!
t0=$(date +%s%N)
row() {
    tail -n 1 "$out/$1" | awk -F, -v who="$2" '{
        printf "\r\033[K%s replica back. \033[1mRecovery took %.2f s\033[0m: %s, %.1f MB sent, data identical: %s\n", who, $11 / 1000,
            ($7 > 0 ? "\033[31mwhole database sent again\033[0m" : "\033[32monly the missed writes sent\033[0m"), $9 / 1e6, ($12 == 1 ? "yes" : "NO")
    }'
    busctl --user call org.freedesktop.Notifications /org/freedesktop/Notifications org.freedesktop.Notifications Notify 'susssasa{sv}i' \
        "valkey demo" 0 "" "$3" "$(tail -n 1 "$out/$1" | awk -F, '{printf "Replica back in %.2f s, %.1f MB sent", $11 / 1000, $9 / 1e6}')" 0 0 8000 >/dev/null 2>&1 || true
}
s=running o=running to=0
while [ "$s$o" != donedone ]; do
    now=$((($(date +%s%N) - t0) / 100000000))
    if [ "$o" = running ] && ! kill -0 "$po" 2>/dev/null; then
        o='done' to=$now
        printf '\r\033[KSetup done after %d s. Both replicas reconnect now.\n' $((now / 10))
        row ours "OURS: " "Our build: only the missed writes"
    fi
    if [ "$s" = running ] && ! kill -0 "$ps" 2>/dev/null; then
        s='done'
        row stock "STOCK:" "Stock Valkey: whole database again"
    fi
    if [ "$o" = running ]; then
        printf '\r\033[K  setting up both: loading the database, cutting the replica off, writing while it is away... %d s' $((now / 10))
    elif [ "$s" = running ]; then
        printf '\r\033[K  stock is still copying the whole database: %d.%d s and counting' $(((now - to) / 10)) $(((now - to) % 10))
    fi
    sleep 0.1
done
wait "$ps" || { cat "$out/stock.err"; exit 1; }
wait "$po" || { cat "$out/ours.err"; exit 1; }
