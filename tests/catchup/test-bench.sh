#!/bin/sh
# Checks bench.sh and this folder's README. Needs VALKEY_SRC like bench.sh.
# On a DISK build, TEST_BACKLOG=1mb makes the byte check cover the disk path.
set -eu

: "${VALKEY_SRC:?set VALKEY_SRC to the src folder with valkey-server, valkey-cli and valkey-benchmark}"
here=$(cd "$(dirname "$0")" && pwd)
port=${TEST_PORT:-21700}
fails=0
fail() { echo "FAIL: $*"; fails=$((fails + 1)); }
pass() { echo "ok: $*"; }
answers() { "$VALKEY_SRC/valkey-cli" -p "$1" ping >/dev/null 2>&1; }

work=$(mktemp -d)
pids=""
cleanup() {
    for p in $pids; do kill "$p" 2>/dev/null || true; done
    wait 2>/dev/null || true
    rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Every backticked file name in the README exists in the tests folder.
# shellcheck disable=SC2016 # the backticks are literal
for f in $(grep -oE '`[A-Za-z0-9_./-]+\.(tcl|sh|py|md)`' "$here/README.md" | tr -d '`' | sort -u); do
    [ -n "$(find "$here/.." -name "$(basename "$f")" -print | head -n 1)" ] || fail "README names $f, which does not exist"
done

# Every column of the gap row is described in the README.
# shellcheck disable=SC2016 # the backticks are literal
for c in $(grep -o 'echo "gap_bytes,[a-z0-9_,]*"' "$here/bench.sh" | cut -d'"' -f2 | tr , ' '); do
    grep -q "\`$c\`" "$here/README.md" || fail "README does not describe the column $c"
done

# Only gap and steady run: any other first word is a usage error, never a function or a program on PATH.
code=0
VALKEY_SRC=$VALKEY_SRC "$here/bench.sh" cleanup >"$work/usage.out" 2>&1 || code=$?
if [ "$code" = 2 ] && grep -q '^usage:' "$work/usage.out"; then
    pass "bench.sh rejects an unknown command"
else
    fail "bench.sh cleanup exited $code: $(tail -n 1 "$work/usage.out")"
fi

# A server already on BASE_PORT makes bench.sh stop before touching it. That server is this test's own: one
# already answering on TEST_PORT belongs to someone else, so stop before writing to it.
if answers "$port"; then
    echo "test-bench.sh: something already answers on port $port; set TEST_PORT to a free range" >&2
    exit 1
fi
"$VALKEY_SRC/valkey-server" --port "$port" --save '' --dir "$work" --logfile "$work/other.log" &
srv=$!
pids="$pids $srv"
i=0
until answers "$port"; do
    i=$((i + 1))
    [ "$i" -lt 100 ] || { fail "test server on $port did not start"; exit 1; }
    sleep 0.05
done
kill -0 "$srv" 2>/dev/null || { fail "test server on $port exited; something else answers there"; exit 1; }
"$VALKEY_SRC/valkey-cli" -p "$port" set mine 1 >/dev/null
if BASE_PORT=$port DATASET_MB=1 "$here/bench.sh" gap 1 >"$work/collide.out" 2>&1; then
    fail "bench.sh exited 0 with port $port taken"
else
    pass "bench.sh refused a taken port"
fi
keys=$("$VALKEY_SRC/valkey-cli" -p "$port" dbsize)
[ "$keys" = 1 ] || fail "bench.sh wrote into the server on $port ($keys keys)"

# SIGTERM ends bench.sh with 143 and leaves no server behind.
tport=$((port + 10))
BASE_PORT=$tport DATASET_MB=64 "$here/bench.sh" gap 30 >"$work/term.out" 2>&1 &
bench=$!
i=0
until answers $((tport + 1)); do
    i=$((i + 1))
    [ "$i" -lt 200 ] || { fail "bench.sh never started its replica"; break; }
    sleep 0.05
done
kill -TERM "$bench"
i=0
while kill -0 "$bench" 2>/dev/null; do
    i=$((i + 1))
    [ "$i" -lt 100 ] || { fail "bench.sh still running 5 s after SIGTERM"; kill -KILL "$bench"; break; }
    sleep 0.05
done
code=0
wait "$bench" || code=$?
if [ "$code" = 143 ]; then pass "SIGTERM exit 143"; else fail "SIGTERM exit $code, want 143"; fi
for p in $tport $((tport + 1)); do
    answers "$p" && fail "a server still answers on $p after SIGTERM"
done

# A wait that outlasts WAIT_S fails the run and says what it waited for (the first sync takes the 5 s diskless delay).
if BASE_PORT=$((port + 30)) DATASET_MB=1 WAIT_S=2 "$here/bench.sh" gap 1 >"$work/wait.out" 2>&1; then
    fail "bench.sh exited 0 with WAIT_S=2"
elif grep -q 'gave up after 2s waiting for replica on port' "$work/wait.out"; then
    pass "a stuck wait fails and names itself"
else
    fail "no timeout message: $(tail -n 1 "$work/wait.out")"
fi

ms() { python3 -c 'import time; print(time.time_ns() // 1000000)'; }

# A server that exits at startup fails the run at once and says so, long before WAIT_S.
t0=$(ms)
BASE_PORT=$((port + 60)) WAIT_S=60 PRIMARY_ARGS=--no-such-config "$here/bench.sh" gap 1 >"$work/dead.out" 2>&1 || true
waited=$(($(ms) - t0))
if grep -q 'valkey-server on port .* exited' "$work/dead.out" && [ "$waited" -lt 30000 ]; then
    pass "a server that exits at startup fails the run in $waited ms"
else
    fail "dead server: $waited ms, $(tail -n 1 "$work/dead.out")"
fi

# A server that exits later is caught the same way. The first sync waits the 5 s diskless delay, so the primary
# is still being waited on when it is stopped.
dport=$((port + 61))
BASE_PORT=$dport DATASET_MB=1 WAIT_S=60 "$here/bench.sh" gap 1 >"$work/died.out" 2>&1 &
bench=$!
i=0
until answers $((dport + 1)); do
    i=$((i + 1))
    [ "$i" -lt 200 ] || { fail "bench.sh never started its replica"; break; }
    sleep 0.05
done
victim=$("$VALKEY_SRC/valkey-cli" -p "$dport" info server | tr -d '\r' | awk -F: '$1 == "process_id" { print $2 }')
t0=$(ms)
kill -KILL "$victim"
wait "$bench" || true
waited=$(($(ms) - t0))
if grep -q "valkey-server on port $dport exited" "$work/died.out" && [ "$waited" -lt 30000 ]; then
    pass "a server that exits mid-run fails the run in $waited ms"
else
    fail "dead primary: $waited ms, $(tail -n 1 "$work/died.out")"
fi
kept=$(sed -n 's/^bench.sh: its log is kept at //p' "$work/died.out")
if [ -n "$kept" ] && [ -s "$kept" ]; then
    pass "the log of a server that exited is kept"
    rm -f "$kept"
else
    fail "no kept log: $(tail -n 1 "$work/died.out")"
fi

# A replica that exits during a steady run fails it: the figures would be for fewer replicas than asked for.
sport=$((port + 70))
BASE_PORT=$sport DATASET_MB=1 REPLICAS=1 WAIT_S=60 "$here/bench.sh" steady 200000 >"$work/steady.out" 2>&1 &
bench=$!
i=0
until grep -q '^used_memory=' "$work/steady.out"; do
    i=$((i + 1))
    [ "$i" -lt 400 ] || { fail "bench.sh steady never started its benchmark"; break; }
    sleep 0.05
done
kill -KILL "$("$VALKEY_SRC/valkey-cli" -p $((sport + 1)) info server | tr -d '\r' | awk -F: '$1 == "process_id" { print $2 }')"
code=0
wait "$bench" || code=$?
if [ "$code" != 0 ] && grep -q "valkey-server on port $((sport + 1)) exited" "$work/steady.out"; then
    pass "a replica that exits during a steady run fails it"
else
    fail "steady with a dead replica exited $code: $(tail -n 1 "$work/steady.out")"
fi
rm -f "$(sed -n 's/^bench.sh: its log is kept at //p' "$work/steady.out")"

# A wait gives up only after WAIT_S full seconds, wherever in a second it starts. A server that runs but never
# answers makes the wait for it run out.
mkdir "$work/mute"
ln -s "$VALKEY_SRC/valkey-cli" "$work/mute/valkey-cli"
printf '#!/bin/sh\nexec sleep 30\n' >"$work/mute/valkey-server"
chmod +x "$work/mute/valkey-server"
short=""
for _ in 1 2 3; do
    t0=$(ms)
    VALKEY_SRC="$work/mute" BASE_PORT=$((port + 50)) WAIT_S=1 "$here/bench.sh" gap 1 >"$work/early.out" 2>&1 || true
    waited=$(($(ms) - t0))
    grep -q 'gave up after 1s waiting for valkey-server on port' "$work/early.out" || fail "no timeout message: $(tail -n 1 "$work/early.out")"
    [ "$waited" -ge 1000 ] || short="$short $waited"
done
if [ -z "$short" ]; then pass "WAIT_S=1 waits at least 1 s"; else fail "WAIT_S=1 gave up after$short ms"; fi

# repl_out_bytes covers every byte of a partial catch-up: at least the gap once per replica.
row=$(BASE_PORT=$((port + 20)) DATASET_MB=8 BACKLOG=${TEST_BACKLOG:-10mb} "$here/bench.sh" gap "${TEST_GAP_MB:-4}" "${TEST_REPLICAS:-2}" | tail -n 1)
echo "row: $row"
gap_bytes=$(echo "$row" | cut -d, -f1)
n=$(echo "$row" | cut -d, -f2)
partial=$(echo "$row" | cut -d, -f8)
out=$(echo "$row" | cut -d, -f9)
if [ "$partial" = "$n" ]; then
    if [ "$out" -ge $((n * gap_bytes)) ]; then
        pass "repl_out_bytes $out >= $n x $gap_bytes"
    else
        fail "repl_out_bytes $out < $n x gap $gap_bytes"
    fi
else
    fail "expected $n partial syncs, got $partial (row: $row)"
fi

# Timings do not depend on GNU date: a date that prints %N literally, as BSD date does, still gives numbers.
mkdir "$work/bsd"
gnu_date=$(command -v date)
cat >"$work/bsd/date" <<SHIM
#!/bin/sh
case "\$*" in *N*) echo "\$($gnu_date +%s)%3N" ;; *) exec $gnu_date "\$@" ;; esac
SHIM
chmod +x "$work/bsd/date"
row=$(PATH="$work/bsd:$PATH" BASE_PORT=$((port + 40)) DATASET_MB=1 "$here/bench.sh" gap 1 2>&1 | tail -n 1)
away=$(echo "$row" | cut -d, -f6)
recovery=$(echo "$row" | cut -d, -f11)
case "$away$recovery" in
    '' | *[!0-9]*) fail "timings without GNU date: away_ms '$away', recovery_ms '$recovery' (row: $row)" ;;
    *) pass "timings without GNU date: away_ms $away, recovery_ms $recovery" ;;
esac

if [ "$fails" != 0 ]; then
    echo "$fails failed"
    exit 1
fi
echo "all passed"
