#!/usr/bin/env bash
# Download one file over https with retries and exponential backoff.
#
#   scripts/download_with_retry.sh <url> <output-file> [sha256]
#
# Transient failures (an HTTP error such as GitHub's `618 jwt:expired` or a
# 5xx, a reset, a timeout) are retried: 5 attempts in total, waiting 2, 4, 8
# and 16 s between them, within a total time limit. Every failed attempt is
# logged with the URL, the attempt number and curl's error. When a SHA256 is
# given, a mismatch fails at once and is never retried. The output file is
# written only when the download (and the hash check) succeeded.
#
# Works with old curl releases too (manylinux_2_28 ships curl 7.61, which has
# no --retry-all-errors), so the retry loop is here rather than in curl.
#
# Settings (environment):
#   GIZMOSQL_DOWNLOAD_ATTEMPTS    attempts in total               (default 5)
#   GIZMOSQL_DOWNLOAD_RETRY_DELAY first wait in seconds, doubling (default 2)
#   GIZMOSQL_DOWNLOAD_TIME_LIMIT  total seconds for all attempts  (default 600)
#
# Only https URLs are accepted (redirects included), plus http://127.0.0.1
# for this script's own tests.
set -euo pipefail

if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
    echo "usage: $0 <url> <output-file> [sha256]" >&2
    exit 2
fi
url=$1
output=$2
expected_sha=${3:-}

attempts=${GIZMOSQL_DOWNLOAD_ATTEMPTS:-5}
delay=${GIZMOSQL_DOWNLOAD_RETRY_DELAY:-2}
time_limit=${GIZMOSQL_DOWNLOAD_TIME_LIMIT:-600}
for setting in "$attempts" "$delay" "$time_limit"; do
    case $setting in
        ''|*[!0-9]*) echo "download: GIZMOSQL_DOWNLOAD_* settings must be whole numbers" >&2; exit 2 ;;
    esac
done
[ "$attempts" -ge 1 ] || attempts=1

case $url in
    https://*) protocols="=https" ;;
    http://127.0.0.1:*|http://127.0.0.1/*) protocols="=http" ;;
    *) echo "download: only https URLs are allowed (got ${url})" >&2; exit 2 ;;
esac

sha256_of() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{print $1}'
    else
        shasum -a 256 "$1" | awk '{print $1}'
    fi
}

partial="${output}.part"
error_log="${output}.curl-error"
mkdir -p "$(dirname "$output")"
started=$SECONDS
attempt=1
while :; do
    remaining=$(( time_limit - (SECONDS - started) ))
    [ "$remaining" -ge 1 ] || remaining=1
    rm -f "$partial" "$error_log"
    echo "download: ${url} (attempt ${attempt}/${attempts})"
    # --speed-limit/--speed-time end a stalled transfer long before
    # --max-time, which only bounds a slow but moving one.
    if curl --fail --silent --show-error --location \
            --proto "$protocols" --proto-redir "$protocols" \
            --connect-timeout 30 --speed-limit 1 --speed-time 60 \
            --max-time "$remaining" \
            --output "$partial" "$url" 2>"$error_log"; then
        if [ -n "$expected_sha" ]; then
            actual_sha=$(sha256_of "$partial")
            if [ "$actual_sha" != "$expected_sha" ]; then
                rm -f "$partial" "$error_log"
                echo "download: SHA256 mismatch for ${url} (not retried)" >&2
                echo "  expected: ${expected_sha}" >&2
                echo "  actual:   ${actual_sha}" >&2
                exit 1
            fi
        fi
        mv -f "$partial" "$output"
        rm -f "$error_log"
        if [ "$attempt" -gt 1 ]; then
            echo "download: succeeded on attempt ${attempt}/${attempts}"
        fi
        exit 0
    else
        status=$?
    fi
    last_error=$(tr '\n' ' ' <"$error_log" 2>/dev/null || true)
    rm -f "$partial" "$error_log"
    last_error="curl exit ${status}: ${last_error:-no message}"

    if [ "$attempt" -ge "$attempts" ]; then
        echo "download: giving up on ${url} after ${attempt} attempts; last error: ${last_error}" >&2
        exit 1
    fi
    wait_seconds=$(( delay << (attempt - 1) ))
    elapsed=$(( SECONDS - started ))
    if [ $(( elapsed + wait_seconds )) -ge "$time_limit" ]; then
        echo "download: giving up on ${url} after ${attempt} attempts (${elapsed} s; the ${time_limit} s limit leaves no room for another); last error: ${last_error}" >&2
        exit 1
    fi
    echo "download: attempt ${attempt}/${attempts} of ${url} failed: ${last_error}. Retrying in ${wait_seconds} s." >&2
    sleep "$wait_seconds"
    attempt=$(( attempt + 1 ))
done
