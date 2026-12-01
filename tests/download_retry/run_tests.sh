#!/usr/bin/env bash
# Tests for the download retries in cmake/RetryDownload.cmake and
# scripts/download_with_retry.sh, against a local server (127.0.0.1) that
# fails the first N requests, or every request, with 618 or 503.
#
#   bash tests/download_retry/run_tests.sh
#
# Needs cmake, curl, git and python3. Takes about a minute (one case runs the
# default 2/4/8/16 s backoff in full).
set -uo pipefail
# Run with the default limits whatever the caller exported.
unset GIZMOSQL_DOWNLOAD_ATTEMPTS GIZMOSQL_DOWNLOAD_TIME_LIMIT
# The git case must fail on the server's answer, never wait for a prompt.
export GIT_TERMINAL_PROMPT=0

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/gizmosql-download-retry.XXXXXX")
server_pid=""
cleanup() {
    if [ -n "$server_pid" ]; then
        kill "$server_pid" 2>/dev/null || true
        wait "$server_pid" 2>/dev/null || true
    fi
    rm -rf "$work"
}
trap cleanup EXIT

python3 "$here/flaky_server.py" "$work/port" 2>"$work/server.log" &
server_pid=$!
for _ in $(seq 1 50); do
    [ -s "$work/port" ] && break
    sleep 0.1
done
if [ ! -s "$work/port" ]; then
    echo "FAIL: the test server did not start" >&2
    cat "$work/server.log" >&2
    exit 1
fi
base="http://127.0.0.1:$(cat "$work/port")"
payload_sha=$(printf 'gizmosql download retry test payload\n' | { sha256sum 2>/dev/null || shasum -a 256; } | awk '{print $1}')
wrong_sha=0000000000000000000000000000000000000000000000000000000000000000

failures=0
passed=0
log=""
fail() {
    echo "FAIL: $current: $*" >&2
    echo "----- output -----" >&2
    cat "$log" >&2
    echo "------------------" >&2
    failures=$((failures + 1))
}
# run <name> <expected: pass|fail> <command...>; output goes to $log.
run() {
    current=$1
    local expected=$2
    shift 2
    log="$work/$(echo "$current" | tr -c 'a-zA-Z0-9' '_').log"
    echo "=== $current"
    local status=0
    "$@" >"$log" 2>&1 || status=$?
    if [ "$expected" = pass ] && [ "$status" -ne 0 ]; then
        fail "expected success, exit status $status"
        return 1
    fi
    if [ "$expected" = fail ] && [ "$status" -eq 0 ]; then
        fail "expected a failure, exit status 0"
        return 1
    fi
    return 0
}
expect_log() {
    if ! grep -qF -- "$1" "$log"; then
        fail "output lacks: $1"
        return 1
    fi
}
expect_no_log() {
    if grep -qF -- "$1" "$log"; then
        fail "output should not contain: $1"
        return 1
    fi
}
expect_requests() {
    local count
    count=$(curl --silent --show-error "$base/count/$1")
    if [ "$count" != "$2" ]; then
        fail "expected $2 requests for $1, the server saw $count"
        return 1
    fi
}
ok() {
    echo "    ok"
    passed=$((passed + 1))
}

cmake_download() {  # <url> <dest> [sha256]
    local sha_arg=()
    [ -n "${3:-}" ] && sha_arg=("-DSHA256=$3")
    cmake "-DURL=$1" "-DDEST=$2" ${sha_arg[@]+"${sha_arg[@]}"} -P "$here/download_file.cmake"
}

# ---------------- cmake/RetryDownload.cmake: gizmosql_download_file ----------------
export GIZMOSQL_DOWNLOAD_RETRY_DELAY=1

run "cmake: 618 twice, then success" pass cmake_download "$base/flaky/2/618/c618/json.tar.xz" "$work/c618" \
    && expect_log "attempt 1/5 of $base/flaky/2/618/c618/json.tar.xz failed" \
    && expect_log "618 jwt:expired" \
    && expect_log "Retrying in 1 s" && expect_log "Retrying in 2 s" \
    && expect_log "succeeded on attempt 3/5" \
    && expect_requests c618 3 \
    && cmp -s "$work/c618/payload/json.tar.xz" <(printf 'gizmosql download retry test payload\n') \
    && ok

run "cmake: 503 three times, then success, hash verified" pass \
    cmake_download "$base/flaky/3/503/c503/file.zip" "$work/c503" "$payload_sha" \
    && expect_log "503" && expect_log "succeeded on attempt 4/5" \
    && expect_requests c503 4 && ok

run "cmake: a verified earlier download is reused" pass \
    cmake_download "$base/flaky/3/503/c503/file.zip" "$work/c503" "$payload_sha" \
    && expect_log "reusing" && expect_requests c503 4 && ok

run "cmake: wrong hash fails at once" fail cmake_download "$base/ok/chash/file.zip" "$work/chash" "$wrong_sha" \
    && expect_log "SHA256 mismatch" && expect_log "not retried" \
    && expect_no_log "Retrying" && expect_requests chash 1 \
    && [ ! -e "$work/chash/payload/file.zip" ] && ok

run "cmake: time limit stops the retries" fail env GIZMOSQL_DOWNLOAD_RETRY_DELAY=2 GIZMOSQL_DOWNLOAD_TIME_LIMIT=5 \
    cmake "-DURL=$base/always/503/climit/file.zip" "-DDEST=$work/climit" -P "$here/download_file.cmake" \
    && expect_log "giving up" && expect_log "5 s limit" && expect_requests climit 2 && ok

# The default schedule, in full: 5 attempts, waits of 2, 4, 8 and 16 s.
run "cmake: always 618 gives up after 5 attempts (default backoff)" fail \
    env -u GIZMOSQL_DOWNLOAD_RETRY_DELAY \
    cmake "-DURL=$base/always/618/calways/json.tar.xz" "-DDEST=$work/calways" -P "$here/download_file.cmake" \
    && expect_log "Retrying in 2 s" && expect_log "Retrying in 4 s" \
    && expect_log "Retrying in 8 s" && expect_log "Retrying in 16 s" \
    && expect_log "giving up on $base/always/618/calways/json.tar.xz after 5 attempts" \
    && expect_log "last error: curl error 22" && expect_log "618 jwt:expired" \
    && expect_requests calways 5 && [ ! -e "$work/calways/payload/json.tar.xz" ] && ok

# ---------------- cmake/RetryDownload.cmake: gizmosql_execute_with_download_retry ----------------
step() {  # <mode> <failures> <counter>
    cmake "-DSTEP_MODE=$1" "-DFAILURES=$2" "-DCOUNTER=$3" -P "$here/superbuild_step.cmake"
}
runs() { cat "$1"; }

run "step: download error twice, then success" pass step download 2 "$work/s1" \
    && expect_log "attempt 1/5 failed on a download" && expect_log "618 jwt:expired" \
    && expect_log "succeeded on attempt 3/5" && [ "$(runs "$work/s1")" = 3 ] && ok

run "step: clone error every time gives up after 5 attempts" fail step clone 99 "$work/s2" \
    && expect_log "giving up after 5 attempts" && expect_log "Failed to clone repository" \
    && [ "$(runs "$work/s2")" = 5 ] && ok

run "step: hash mismatch is not retried" fail step hash 99 "$work/s3" \
    && expect_log "hash mismatch (not retried)" && expect_no_log "Retrying" \
    && [ "$(runs "$work/s3")" = 1 ] && ok

run "step: a compile error is not retried" fail step compile 99 "$work/s4" \
    && expect_no_log "Retrying" && [ "$(runs "$work/s4")" = 1 ] && ok

# Real ExternalProject superbuilds, so the wrapper sees what CMake and git print.
real() {  # <work> <kind> <source> [sha256]
    local sha_arg=()
    [ -n "${4:-}" ] && sha_arg=("-DSHA256=$4")
    cmake "-DWORK=$1" "-DKIND=$2" "-DSOURCE=$3" ${sha_arg[@]+"${sha_arg[@]}"} -P "$here/real_superbuild.cmake"
}

run "superbuild: ExternalProject URL answers 618 twice, then success" pass \
    real "$work/r1" url "$base/flaky/2/618/r1/sqlite.tar.gz" \
    && expect_log "Each download failed!" && expect_log "succeeded on attempt 3/5" \
    && expect_requests r1 3 && ok

run "superbuild: ExternalProject URL with a wrong hash is not retried" fail \
    real "$work/r2" url "$base/ok/r2/sqlite.tar.gz" "$wrong_sha" \
    && expect_no_log "Retrying" && ok

run "superbuild: git clone answering 502 every time gives up after 5 attempts" fail \
    real "$work/r3" git "$base/always/502/r3/repo.git" \
    && expect_log "Failed to clone repository" && expect_log "giving up after 5 attempts" \
    && expect_log "Retrying in 8 s" && ok

# ---------------- scripts/download_with_retry.sh ----------------
dl="$root/scripts/download_with_retry.sh"

run "shell: 618 twice, then success" pass bash "$dl" "$base/flaky/2/618/sh618/json.tar.xz" "$work/sh618/json.tar.xz" "$payload_sha" \
    && expect_log "attempt 1/5 of $base/flaky/2/618/sh618/json.tar.xz failed: curl exit 22" \
    && expect_log "618" && expect_log "Retrying in 1 s" && expect_log "succeeded on attempt 3/5" \
    && expect_requests sh618 3 \
    && cmp -s "$work/sh618/json.tar.xz" <(printf 'gizmosql download retry test payload\n') && ok

run "shell: always 503 gives up after 5 attempts" fail bash "$dl" "$base/always/503/sh503/f.tar.gz" "$work/sh503/f.tar.gz" \
    && expect_log "giving up" && expect_log "after 5 attempts" && expect_log "Retrying in 8 s" \
    && expect_requests sh503 5 && [ ! -e "$work/sh503/f.tar.gz" ] && ok

run "shell: wrong hash fails at once" fail bash "$dl" "$base/ok/shhash/f.tar.gz" "$work/shhash/f.tar.gz" "$wrong_sha" \
    && expect_log "SHA256 mismatch" && expect_no_log "Retrying" \
    && expect_requests shhash 1 && [ ! -e "$work/shhash/f.tar.gz" ] && ok

run "shell: plain http to another host is refused" fail bash "$dl" "http://example.invalid/f.tar.gz" "$work/shhttp/f" \
    && expect_log "only https URLs are allowed" && ok

echo
echo "download retry tests: $passed passed, $failures failed"
if [ "$failures" -ne 0 ]; then
    exit 1
fi
exit 0
