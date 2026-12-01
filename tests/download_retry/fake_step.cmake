# A stand-in for an ExternalProject superbuild step. Counts its runs in
# COUNTER and fails the first FAILURES runs with the output of STEP_MODE:
#   download  CMake's downloader giving up on an HTTP error
#   clone     CMake's git clone script giving up
#   hash      a downloaded archive with the wrong hash
#   compile   an ordinary build failure
# Script mode sets no policies by default; use the build's own minimum.
cmake_minimum_required(VERSION 3.25)
set(runs 0)
if(EXISTS "${COUNTER}")
    file(READ "${COUNTER}" runs)
endif()
math(EXPR runs "${runs} + 1")
file(WRITE "${COUNTER}" "${runs}")
if(runs GREATER FAILURES)
    message("fake step: run ${runs} succeeded")
    return()
endif()

if(STEP_MODE STREQUAL "download")
    message(FATAL_ERROR "Each download failed!
    error: downloading 'https://github.com/nlohmann/json/releases/download/v3.12.0/json.tar.xz' failed
          status_code: 22
          status_string: \"HTTP response code said error\"
          log:
          --- LOG BEGIN ---
          HTTP/1.1 618 jwt:expired
          --- LOG END ---")
elseif(STEP_MODE STREQUAL "clone")
    message("fatal: unable to access 'https://github.com/duckdb/duckdb/': The requested URL returned error: 502")
    message(FATAL_ERROR "Failed to clone repository: 'https://github.com/duckdb/duckdb'")
elseif(STEP_MODE STREQUAL "hash")
    message(FATAL_ERROR "error: SHA256 hash of
  /tmp/x.tar.gz
does not match expected value
  expected: 'aaaa'
    actual: 'bbbb'")
else()
    message("src/foo.cpp:1:1: error: expected ';' after expression")
    message(FATAL_ERROR "ninja: build stopped: subcommand failed.")
endif()
