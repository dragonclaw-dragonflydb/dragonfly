#!/bin/bash
set -eo pipefail

usage() {
    cat <<EOF
Usage: ./bench_v2.sh [binary] [mode] [runs] [tag] [ver] [threads]
  binary:   path to dragonfly binary (default: ./build-opt/dragonfly)
  mode:     throughput | fragmentation | pubsub | all (default: all)
  runs:     how many times to repeat the full benchmark (default: 3)
            If runs > 1, a final median report is printed at the end.
  tag:      optional label for the log file.
            If given, log file is: {tag}_{HHMMSS}.log
            If omitted:             bench_v2_{mode}_{sha}_{YYYYMMDD_HHMMSS}.log
  ver:      which version(s) to run: v1 | v2 | both (default: both)
  threads:  number of proactor threads for dragonfly (default: 2)

Modes:
  throughput     - 50 clients, 2KB SET, heavy saturation.
  fragmentation  - 1 client, 2KB SET, max_busy_read_usec=50000.
  pubsub         - 10 subscribers, PUBLISH fan-out via dispatch_q_.
  all            - Run all modes sequentially.

Examples:
  ./bench_v2.sh ./build-opt/dragonfly pubsub 5 my_tag v2
  ./bench_v2.sh ./build-opt/dragonfly all 3 baseline both
EOF
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
    usage
    exit 0
fi

DFLY_BIN=${1:-"./build-opt/dragonfly"}
MODE=${2:-"all"}
RUNS=${3:-3}
TAG=${4:-""}
VER=${5:-"both"}
PROACTOR_THREADS=${6:-2}
PORT=6399
ADMIN_PORT=8099
GIT_SHA=$(git rev-parse --short HEAD 2>/dev/null || echo "nogit")
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
if [[ -n "$TAG" ]]; then
    LOG_FILE="${TAG}_$(date +%H%M%S).log"
else
    LOG_FILE="bench_v2_${MODE}_${GIT_SHA}_${TIMESTAMP}.log"
fi
ACCUM_FILE=$(mktemp)
DFLY_LOG=$(mktemp)

ulimit -n 4096 2>/dev/null || true

# Global PID tracking for cleanup.
DFLY_PID=""
SUB_PIDS=()

cleanup() {
    local exit_code=$?
    echo ""
    echo "[*] Cleaning up (exit_code=$exit_code)..."

    # Kill subscriber processes
    for pid in "${SUB_PIDS[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    SUB_PIDS=()

    # Kill dragonfly
    if [[ -n "$DFLY_PID" ]]; then
        kill "$DFLY_PID" 2>/dev/null || true
        wait "$DFLY_PID" 2>/dev/null || true
        DFLY_PID=""
    fi

    rm -f "$ACCUM_FILE"
    rm -f "$DFLY_LOG"
    echo "[*] Done."
}
trap cleanup EXIT INT TERM

NUM_CPUS=$(nproc)

# Validate: require at least 1 CPU left over for memtier after dragonfly is pinned.
if [[ $PROACTOR_THREADS -ge $NUM_CPUS ]]; then
    echo "[!] Error: threads=${PROACTOR_THREADS} >= available CPUs (${NUM_CPUS})."
    echo "    Leave at least 1 CPU for memtier. Max allowed: $((NUM_CPUS - 1))."
    exit 1
fi

# Dragonfly gets cores 0..(PROACTOR_THREADS-1).
# Client tools get the next 2 cores, capped at the last available CPU.
DFLY_CPUS=$(seq -s ',' 0 $((PROACTOR_THREADS - 1)))
CLIENT_CORES_START=${PROACTOR_THREADS}
CLIENT_CORES_END=$((PROACTOR_THREADS + 1))
[[ $CLIENT_CORES_END -ge $NUM_CPUS ]] && CLIENT_CORES_END=$((NUM_CPUS - 1))
CLIENT_CPUS=$(seq -s ',' ${CLIENT_CORES_START} ${CLIENT_CORES_END})

if [[ $CLIENT_CORES_END -eq $CLIENT_CORES_START ]]; then
    echo "[!] Warning: Only 1 CPU core left for client tools (core ${CLIENT_CORES_START})."
fi

DFLY_TASKSET="taskset -c ${DFLY_CPUS}"
CLIENT_TASKSET="taskset -c ${CLIENT_CPUS}"

wait_for_server() {
    local timeout=${1:-10}
    local elapsed=0
    while ! redis-cli -p $PORT ping > /dev/null 2>&1; do
        # Abort instantly if the dragonfly process died (e.g. port conflict, segfault).
        if [[ -n "$DFLY_PID" ]] && ! kill -0 "$DFLY_PID" 2>/dev/null; then
            echo "[!] Dragonfly (PID $DFLY_PID) died during startup — port $PORT likely in use."
            DFLY_PID=""
            return 1
        fi
        sleep 0.2
        elapsed=$(( elapsed + 1 ))
        if [[ $elapsed -ge $(( timeout * 5 )) ]]; then
            echo "[!] Error: Dragonfly did not become ready within ${timeout}s."
            return 1
        fi
    done
}

get_send_count() {
    local raw
    raw=$(curl -s --max-time 2 "http://127.0.0.1:${ADMIN_PORT}/metrics" 2>/dev/null) || true
    local val
    val=$(echo "$raw" | tr -d '\r' | grep '^dragonfly_reply_total' | awk '{sum += $2} END {print (sum ? sum : 0)}') || true
    echo "${val:-0}"
}

# Verify that the metrics endpoint is reachable and the reply counter is non-zero after warmup.
# Prints a warning (once) if syscall tracking will silently report 0.
_metrics_verified=0
verify_metrics_endpoint() {
    [[ $_metrics_verified -eq 1 ]] && return
    _metrics_verified=1

    # Warm up: send a few commands so the counter is definitely non-zero
    redis-cli -p $PORT SET __bench_probe__ 1 > /dev/null 2>&1 || true
    redis-cli -p $PORT GET __bench_probe__ > /dev/null 2>&1 || true

    local raw sample
    raw=$(curl -s --max-time 2 "http://127.0.0.1:${ADMIN_PORT}/metrics" 2>/dev/null) || true
    sample=$(echo "$raw" | tr -d '\r' | grep '^dragonfly_reply_total') || true

    if [[ -z "$raw" ]]; then
        echo ""
        echo "[!] WARNING: curl http://127.0.0.1:${ADMIN_PORT}/metrics returned empty."
        echo "    SEND_SYSCALLS will show 0. Check that the server started correctly."
        echo ""
    elif [[ -z "$sample" ]]; then
        echo ""
        echo "[!] WARNING: /metrics reachable but 'dragonfly_reply_total' not found."
        echo "    Matching lines from /metrics:"
        echo "$raw" | tr -d '\r' | grep -i 'reply' || echo "    (none)"
        echo ""
    fi
}

# run_bench <v2_flag> <label> <threads> <clients> <data_size> <pipelines...> <extra_dfly_flags...>
run_bench() {
    local v2_flag=$1; shift
    local label=$1; shift
    local threads=$1; shift
    local clients=$1; shift
    local data_size=$1; shift
    local mode_name=$1; shift
    # Remaining positional args: pipeline sizes
    local pipelines=()
    while [[ $# -gt 0 && "$1" != "--" ]]; do
        pipelines+=("$1"); shift
    done
    [[ "${1:-}" == "--" ]] && shift
    # Remaining: extra dragonfly flags
    local extra_flags=("$@")

    echo ""
    echo ">>> Starting Dragonfly [${label}] mode=${mode_name} (io_loop_v2=${v2_flag})"
    $DFLY_TASKSET "$DFLY_BIN" \
        --proactor_threads="${PROACTOR_THREADS}" \
        --enable_resp_io_loop_v2="${v2_flag}" \
        --port=$PORT \
        --admin_port=$ADMIN_PORT \
        "${extra_flags[@]}" \
        > "$DFLY_LOG" 2>&1 &
    DFLY_PID=$!

    if ! wait_for_server 10; then
        echo "[!] Dragonfly log tail:"; tail -20 "$DFLY_LOG"
        exit 1
    fi

    redis-cli -p $PORT PING > /dev/null
    verify_metrics_endpoint

    if ! command -v memtier_benchmark > /dev/null 2>&1; then
        echo "[!] memtier_benchmark not found in PATH."
        exit 1
    fi

    RESULTS_TMP=$(mktemp)
    echo -e "PIPELINE\tRPS\tAVG_LAT(ms)\tSEND_SYSCALLS" > "$RESULTS_TMP"

    for PIPELINE in "${pipelines[@]}"; do
        echo "  [+] pipeline=$PIPELINE ..."

        SENDS_BEFORE=$(get_send_count)

        OUTPUT=$($CLIENT_TASKSET memtier_benchmark \
            -s 127.0.0.1 \
            -p $PORT \
            -t "$threads" \
            -c "$clients" \
            --pipeline="$PIPELINE" \
            --ratio=1:0 \
            -d "$data_size" \
            --key-pattern=R:R \
            --key-prefix=bench \
            -n 30000 \
            --hide-histogram 2>&1) || true

        SENDS_AFTER=$(get_send_count)
        SEND_DELTA=$(( SENDS_AFTER - SENDS_BEFORE ))

        RPS=$(echo "$OUTPUT"     | grep "^Totals" | awk '{print $2}')
        LATENCY=$(echo "$OUTPUT" | grep "^Totals" | awk '{print $5}')
        RPS=${RPS:-"Error"}
        LATENCY=${LATENCY:-"Error"}

        echo -e "$PIPELINE\t$RPS\t$LATENCY\t$SEND_DELTA" >> "$RESULTS_TMP"
        echo "${label}|${mode_name}|${PIPELINE}|${RPS}|${LATENCY}|${SEND_DELTA}" >> "$ACCUM_FILE"
    done

    stop_dragonfly

    echo ""
    echo "====================================================="
    printf "  %-4s  %s  (commit: %s)\n" "$label" "$mode_name" "$GIT_SHA"
    echo "====================================================="
    column -t -s $'\t' "$RESULTS_TMP"
    echo "====================================================="
    rm "$RESULTS_TMP"
}

stop_dragonfly() {
    if [[ -n "$DFLY_PID" ]]; then
        kill "$DFLY_PID" 2>/dev/null || true
        # Wait up to 6s for clean shutdown, then force-kill.
        local i=0
        while kill -0 "$DFLY_PID" 2>/dev/null && (( i < 40 )); do
            sleep 0.15; i=$(( i + 1 ))
        done
        if kill -0 "$DFLY_PID" 2>/dev/null; then
            echo "[!] Dragonfly didn't exit after SIGTERM, sending SIGKILL"
            kill -9 "$DFLY_PID" 2>/dev/null || true
            sleep 0.4
        fi
        wait "$DFLY_PID" 2>/dev/null || true
        DFLY_PID=""
    fi
    sleep 0.6  # let OS fully release the TCP port
}

print_final_report() {
    [[ $RUNS -le 1 ]] && return
    echo ""
    echo "======================================================"
    echo "  MEDIAN RESULTS ($RUNS runs, commit: $GIT_SHA)"
    echo "======================================================"
    awk -F'|' '
    function get_median(bk, n,    i, j, tmp, arr) {
        if (n == 0) return 0
        for (i = 1; i <= n; i++) arr[i] = vals[bk, i]
        for (i = 1; i < n; i++)
            for (j = i + 1; j <= n; j++)
                if (arr[j] < arr[i]) { tmp = arr[i]; arr[i] = arr[j]; arr[j] = tmp }
        return arr[int((n + 1) / 2)]
    }
    {
        key = $1 SUBSEP $2 SUBSEP $3
        if (!(key in seen)) {
            seen[key] = 1
            order[++n] = key
            lbl[key] = $1; mod[key] = $2; pip[key] = $3
        }
        if ($4+0 > 0) { rps_n[key]++; vals["r" SUBSEP key, rps_n[key]] = $4 }
        if ($5+0 > 0) { lat_n[key]++; vals["l" SUBSEP key, lat_n[key]] = $5 }
        sys_sum[key] += $6; sys_cnt[key]++
    }
    END {
        prev_group = ""
        for (i = 1; i <= n; i++) {
            k = order[i]
            g = lbl[k] SUBSEP mod[k]
            if (g != prev_group) {
                if (prev_group != "") print "====================================================="
                print ""
                printf "  %-4s  %s\n", lbl[k], mod[k]
                print "====================================================="
                print "PIPELINE\tRPS\tAVG_LAT(ms)\tSEND_SYSCALLS"
                prev_group = g
            }
            rps_med = get_median("r" SUBSEP k, rps_n[k])
            lat_med = get_median("l" SUBSEP k, lat_n[k])
            printf "%s\t%.2f\t%.5f\t%.0f\n", pip[k], rps_med, lat_med, sys_sum[k]/sys_cnt[k]
        }
        print "====================================================="
    }
    ' "$ACCUM_FILE" | column -t -s $'\t'
}

# ---------- MODE: throughput ----------
# 50 concurrent clients saturate the server.  Both V1 and V2 batch well.
# Purpose: regression-guard for peak RPS; confirms V2 doesn't lose throughput.
run_throughput() {
    if [[ "$VER" != "v2" ]]; then
        _metrics_verified=0
        run_bench false "V1" 2 25 2048 "throughput" 1 10 100 500
    fi
    if [[ "$VER" != "v1" ]]; then
        _metrics_verified=0
        run_bench true  "V2" 2 25 2048 "throughput" 1 10 100 500
    fi
}

# ---------- MODE: fragmentation ----------
# 1 client, large payloads, max_busy_read_usec=50000.
# Mirrors test_reply_count: V1's read fiber spin-accumulates fragments for 50ms
# while V2 flushes after each partial read.
# Purpose: expose V2's per-fragment unconditional flush penalty.
run_fragmentation() {
    if [[ "$VER" != "v2" ]]; then
        _metrics_verified=0
        run_bench false "V1" 1 1 2048 "fragmentation" 1 10 100 500 -- --max_busy_read_usec=50000
    fi
    if [[ "$VER" != "v1" ]]; then
        _metrics_verified=0
        run_bench true  "V2" 1 1 2048 "fragmentation" 1 10 100 500 -- --max_busy_read_usec=50000
    fi
}

# ---------- MODE: pubsub ----------
# 10 subscribers on a single channel, 5 publisher clients, 128-byte messages.
# Each PUBLISH fans out to all subscribers via dispatch_q_.
# Purpose: measure whether deferred flushing coalesces subscriber deliveries.
# Key metric: SEND_SYSCALLS — fewer means better coalescing.

# run_pubsub_bench <v2_flag> <label> <num_subscribers> <num_messages> <pipelines...>
#                  [-- extra_dfly_flags...]
run_pubsub_bench() {
    local v2_flag=$1; shift
    local label=$1; shift
    local num_subs=$1; shift
    local num_msgs=$1; shift
    local pipelines=()
    while [[ $# -gt 0 && "$1" != "--" ]]; do
        pipelines+=("$1"); shift
    done
    [[ "${1:-}" == "--" ]] && shift
    local extra_flags=("$@")

    echo ""
    echo ">>> Starting Dragonfly [${label}] mode=pubsub (io_loop_v2=${v2_flag})"
    $DFLY_TASKSET "$DFLY_BIN" \
        --proactor_threads="${PROACTOR_THREADS}" \
        --enable_resp_io_loop_v2="${v2_flag}" \
        --port=$PORT \
        --admin_port=$ADMIN_PORT \
        "${extra_flags[@]}" \
        > "$DFLY_LOG" 2>&1 &
    DFLY_PID=$!

    if ! wait_for_server 10; then
        echo "[!] Dragonfly log tail:"; tail -20 "$DFLY_LOG"
        exit 1
    fi

    verify_metrics_endpoint

    if ! command -v redis-benchmark > /dev/null 2>&1; then
        echo "[!] redis-benchmark not found in PATH."
        exit 1
    fi

    RESULTS_TMP=$(mktemp)
    echo -e "PIPELINE\tPUB_RPS\tSEND_SYSCALLS\tSUBSCRIBERS" > "$RESULTS_TMP"

    local msg_payload
    msg_payload=$(printf '%128s' | tr ' ' 'X')

    for PIPELINE in "${pipelines[@]}"; do
        echo "  [+] pipeline=$PIPELINE, subscribers=$num_subs ..."

        # Launch subscriber processes pinned to memtier cores
        SUB_PIDS=()
        for ((s = 0; s < num_subs; s++)); do
            $CLIENT_TASKSET redis-cli -p $PORT SUBSCRIBE bench_chan > /dev/null 2>&1 &
            SUB_PIDS+=($!)
        done
        sleep 1.2  # let all subscribers register

        SENDS_BEFORE=$(get_send_count)

        # Publish using redis-benchmark; -c 5 publisher clients, -P pipeline depth.
        # Timeout after 60s to prevent infinite hang if server deadlocks.
        OUTPUT=$(timeout 60 $CLIENT_TASKSET redis-benchmark -p "$PORT" -n "$num_msgs" -P "$PIPELINE" \
            -c 5 -q publish bench_chan "$msg_payload" 2>&1) || true

        SENDS_AFTER=$(get_send_count)
        SEND_DELTA=$(( SENDS_AFTER - SENDS_BEFORE ))

        # redis-benchmark -q uses \r (carriage return) for progress updates,
        # so the progress "rps=0.0 ..." and the final summary land on the
        # same line.  Convert \r → \n first to split them, then pick the
        # summary line that contains "requests per second".
        RPS=$(echo "$OUTPUT" | tr '\r' '\n' | grep -i 'requests per second' | tail -n 1 | grep -oP '[0-9]+\.[0-9]+' | head -n 1)
        RPS=${RPS:-"Error"}

        # Tear down subscribers (kill, brief wait, then SIGKILL stragglers)
        for pid in "${SUB_PIDS[@]}"; do
            kill "$pid" 2>/dev/null || true
        done
        sleep 0.3
        for pid in "${SUB_PIDS[@]}"; do
            kill -9 "$pid" 2>/dev/null || true
        done
        wait "${SUB_PIDS[@]}" 2>/dev/null || true
        SUB_PIDS=()

        echo -e "${PIPELINE}\t${RPS}\t${SEND_DELTA}\t${num_subs}" >> "$RESULTS_TMP"
        echo "${label}|pubsub|${PIPELINE}|${RPS}||${SEND_DELTA}" >> "$ACCUM_FILE"
    done

    stop_dragonfly

    echo ""
    echo "====================================================="
    printf "  %-4s  %s  (commit: %s)\n" "$label" "pubsub" "$GIT_SHA"
    echo "====================================================="
    column -t -s $'\t' "$RESULTS_TMP"
    echo "====================================================="
    rm "$RESULTS_TMP"
}

run_pubsub() {
    if [[ "$VER" != "v2" ]]; then
        _metrics_verified=0
        run_pubsub_bench false "V1" 10 50000 1 10 100
    fi
    if [[ "$VER" != "v1" ]]; then
        _metrics_verified=0
        run_pubsub_bench true  "V2" 10 50000 1 10 100
    fi
}

# ---------- Main ----------
run_selected_modes() {
    case "$MODE" in
        throughput)    run_throughput ;;
        fragmentation) run_fragmentation ;;
        pubsub)        run_pubsub ;;
        all)           run_throughput; run_fragmentation; run_pubsub ;;
    esac
}

case "$MODE" in
    throughput|fragmentation|pubsub|all)
        {
            for ((r=1; r<=RUNS; r++)); do
                [[ $RUNS -gt 1 ]] && echo "" && echo "############## Run $r / $RUNS ##############"
                run_selected_modes
            done
            print_final_report
        } 2>&1 | tee "$LOG_FILE"
        ;;
    *)
        echo "Unknown mode: $MODE"
        echo "Usage: $0 [binary] [throughput|fragmentation|pubsub|all] [runs]"
        exit 1
        ;;
esac

echo ""
echo "Full log saved to: $LOG_FILE"
