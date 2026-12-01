# Network downloads with retries and exponential backoff.
#
# GitHub release assets (and other hosts) sometimes fail for a few seconds:
# `HTTP/1.1 618 jwt:expired`, 5xx answers, resets, timeouts. CMake's own
# downloader (FetchContent / ExternalProject URL) retries only a few curl
# connection errors and gives up on any HTTP error at once ("Each download
# failed!"), and its git clone retries three times with no wait. A single
# transient error then fails a whole CI job. Everything here retries with
# exponential backoff, up to a limit, and logs every failed attempt.
#
# Lines of the final error messages start with spaces so CMake prints them
# as they are instead of re-wrapping the URL across lines.
#
# Settings (CMake variable, or environment variable of the same name):
#   GIZMOSQL_DOWNLOAD_ATTEMPTS    attempts in total            (default 5)
#   GIZMOSQL_DOWNLOAD_RETRY_DELAY first wait in seconds; each
#                                 later wait doubles           (default 2: 2, 4, 8, 16 s)
#   GIZMOSQL_DOWNLOAD_TIME_LIMIT  gizmosql_download_file only: total seconds
#                                 for all attempts and waits   (default 600)
#
# gizmosql_download_file(NAME <name> URL <url> [SHA256 <hex>]
#                        [DESTINATION_DIR <dir>] OUTPUT_VARIABLE <var>)
#   Downloads <url> into <dir>/<name>/<file name of the URL> (default dir:
#   ${CMAKE_BINARY_DIR}/_downloads) and sets <var> to the local path, to hand
#   to FetchContent_Declare / ExternalProject_Add as URL. An existing complete
#   download is reused (when SHA256 is given, only if it matches). A hash
#   mismatch on a fresh download fails at once and is never retried. Only
#   https URLs are accepted, plus http://127.0.0.1 for this file's tests.
#
# gizmosql_execute_with_download_retry([DESCRIPTION <text>]
#                                      [WORKING_DIRECTORY <dir>] COMMAND ...)
#   Runs one superbuild step (e.g. `cmake --build .` of an ExternalProject
#   superbuild) like execute_process(... COMMAND_ERROR_IS_FATAL ANY), with its
#   output shown live. When the step fails and its output shows a failed
#   download or git clone/fetch, the step is run again after a backoff wait;
#   ExternalProject resumes at the step that failed, so finished work is not
#   repeated. Any other failure, and any hash mismatch, fails at once.

include_guard(GLOBAL)
# The functions below keep these policies wherever they are called from
# (including `cmake -P` scripts, which set none).
cmake_policy(PUSH)
cmake_policy(VERSION 3.25)

function(_gizmosql_download_setting name default out_var)
    if(DEFINED ${name} AND NOT "${${name}}" STREQUAL "")
        set(value "${${name}}")
    elseif(DEFINED ENV{${name}} AND NOT "$ENV{${name}}" STREQUAL "")
        set(value "$ENV{${name}}")
    else()
        set(value "${default}")
    endif()
    if(NOT value MATCHES "^[0-9]+$")
        message(FATAL_ERROR "${name} must be a whole number of attempts/seconds (got '${value}')")
    endif()
    set(${out_var} "${value}" PARENT_SCOPE)
endfunction()

# Wait before attempt number <next_attempt> (2, 3, ...): delay * 2^(next_attempt - 2).
function(_gizmosql_download_backoff next_attempt out_var)
    _gizmosql_download_setting(GIZMOSQL_DOWNLOAD_RETRY_DELAY 2 delay)
    math(EXPR exponent "${next_attempt} - 2")
    math(EXPR wait "${delay} << ${exponent}")
    set(${out_var} "${wait}" PARENT_SCOPE)
endfunction()

function(gizmosql_download_file)
    cmake_parse_arguments(PARSE_ARGV 0 ARG "" "NAME;URL;SHA256;DESTINATION_DIR;OUTPUT_VARIABLE" "")
    foreach(required NAME URL OUTPUT_VARIABLE)
        if(NOT ARG_${required})
            message(FATAL_ERROR "gizmosql_download_file: ${required} is required")
        endif()
    endforeach()
    if(NOT ARG_URL MATCHES "^https://" AND NOT ARG_URL MATCHES "^http://127\\.0\\.0\\.1[:/]")
        message(FATAL_ERROR "gizmosql_download_file: only https URLs are allowed (got ${ARG_URL})")
    endif()
    if(NOT ARG_DESTINATION_DIR)
        set(ARG_DESTINATION_DIR "${CMAKE_BINARY_DIR}/_downloads")
    endif()
    if(ARG_SHA256)
        string(TOLOWER "${ARG_SHA256}" ARG_SHA256)
        if(NOT ARG_SHA256 MATCHES "^[0-9a-f]+$")
            message(FATAL_ERROR "gizmosql_download_file: SHA256 for ${ARG_NAME} is not a hex digest")
        endif()
        string(LENGTH "${ARG_SHA256}" sha_length)
        if(NOT sha_length EQUAL 64)
            message(FATAL_ERROR "gizmosql_download_file: SHA256 for ${ARG_NAME} is not a hex digest")
        endif()
    endif()

    string(REGEX REPLACE "[?#].*$" "" url_path "${ARG_URL}")
    get_filename_component(file_name "${url_path}" NAME)
    if(file_name STREQUAL "")
        set(file_name "${ARG_NAME}.download")
    endif()
    set(target "${ARG_DESTINATION_DIR}/${ARG_NAME}/${file_name}")
    set(partial "${target}.part")

    # A complete earlier download (only ever written by the rename below).
    if(EXISTS "${target}")
        if(NOT ARG_SHA256)
            message(STATUS "Download ${ARG_NAME}: reusing ${target}")
            set(${ARG_OUTPUT_VARIABLE} "${target}" PARENT_SCOPE)
            return()
        endif()
        file(SHA256 "${target}" existing_hash)
        if(existing_hash STREQUAL ARG_SHA256)
            message(STATUS "Download ${ARG_NAME}: reusing ${target} (SHA256 verified)")
            set(${ARG_OUTPUT_VARIABLE} "${target}" PARENT_SCOPE)
            return()
        endif()
        file(REMOVE "${target}")
    endif()

    _gizmosql_download_setting(GIZMOSQL_DOWNLOAD_ATTEMPTS 5 attempts)
    _gizmosql_download_setting(GIZMOSQL_DOWNLOAD_TIME_LIMIT 600 time_limit)
    if(attempts LESS 1)
        set(attempts 1)
    endif()
    string(TIMESTAMP started "%s" UTC)
    set(attempt 1)
    set(last_error "")
    while(TRUE)
        string(TIMESTAMP now "%s" UTC)
        math(EXPR remaining "${time_limit} - (${now} - ${started})")
        if(remaining LESS 1)
            set(remaining 1)
        endif()
        # Inactivity catches a stalled transfer long before the attempt's
        # overall timeout, which only bounds a slow but moving one.
        set(inactivity 60)
        if(remaining LESS inactivity)
            set(inactivity "${remaining}")
        endif()
        file(REMOVE "${partial}")
        message(STATUS "Download ${ARG_NAME}: ${ARG_URL} (attempt ${attempt}/${attempts})")
        file(DOWNLOAD "${ARG_URL}" "${partial}"
            STATUS status
            LOG log
            TIMEOUT ${remaining}
            INACTIVITY_TIMEOUT ${inactivity}
            TLS_VERIFY ON)
        list(GET status 0 status_code)
        list(GET status 1 status_string)
        if(status_code EQUAL 0)
            if(ARG_SHA256)
                file(SHA256 "${partial}" actual_hash)
                if(NOT actual_hash STREQUAL ARG_SHA256)
                    file(REMOVE "${partial}")
                    # Not a transient error: retrying would download the same
                    # wrong bytes, or hide a tampered or changed upstream file.
                    message(FATAL_ERROR
                        "  Download ${ARG_NAME}: SHA256 mismatch for ${ARG_URL} (not retried)\n"
                        "  expected: ${ARG_SHA256}\n"
                        "  actual:   ${actual_hash}")
                endif()
            endif()
            file(RENAME "${partial}" "${target}")
            if(attempt GREATER 1)
                message(STATUS "Download ${ARG_NAME}: succeeded on attempt ${attempt}/${attempts}")
            endif()
            set(${ARG_OUTPUT_VARIABLE} "${target}" PARENT_SCOPE)
            return()
        endif()

        # Name the HTTP answer when there was one (e.g. "HTTP/1.1 618 jwt:expired").
        set(last_error "curl error ${status_code}: ${status_string}")
        string(REGEX MATCHALL "HTTP/[0-9.]+ [0-9][0-9][0-9][^\r\n]*" http_lines "${log}")
        if(http_lines)
            list(GET http_lines -1 http_line)
            string(STRIP "${http_line}" http_line)
            string(APPEND last_error " (${http_line})")
        endif()
        file(REMOVE "${partial}")

        if(attempt GREATER_EQUAL attempts)
            message(FATAL_ERROR
                "  Download ${ARG_NAME}: giving up on ${ARG_URL} after ${attempt} attempts\n"
                "  last error: ${last_error}")
        endif()
        math(EXPR next_attempt "${attempt} + 1")
        _gizmosql_download_backoff(${next_attempt} wait)
        string(TIMESTAMP now "%s" UTC)
        math(EXPR elapsed "${now} - ${started}")
        math(EXPR projected "${elapsed} + ${wait}")
        if(projected GREATER_EQUAL time_limit)
            message(FATAL_ERROR
                "  Download ${ARG_NAME}: giving up on ${ARG_URL} after ${attempt} attempts "
                "(${elapsed} s; the ${time_limit} s limit leaves no room for another)\n"
                "  last error: ${last_error}")
        endif()
        message(NOTICE
            "Download ${ARG_NAME}: attempt ${attempt}/${attempts} of ${ARG_URL} failed: "
            "${last_error}. Retrying in ${wait} s.")
        execute_process(COMMAND "${CMAKE_COMMAND}" -E sleep "${wait}")
        set(attempt "${next_attempt}")
    endwhile()
endfunction()

function(gizmosql_execute_with_download_retry)
    cmake_parse_arguments(PARSE_ARGV 0 ARG "" "DESCRIPTION;WORKING_DIRECTORY" "COMMAND")
    # Output of a failed superbuild step that means a download or git transfer
    # failed. CMake's downloader prints "Each download failed!" followed by one
    # "error: downloading '<url>' failed" entry per failed transfer; a hash
    # mismatch alone ends in the same message with no such entry, so it does not
    # match. The git patterns are the transport errors git and CMake's
    # gitclone/gitupdate scripts print.
    set(download_failure_regex
        "Each download failed![\r\n \t]+error: downloading '[^']*' failed|Failed to clone repository: '[^']*'|Failed to update submodules in|fatal: unable to access '[^']*'[^\r\n]*|fatal: the remote end hung up unexpectedly|error: RPC failed[^\r\n]*|fatal: early EOF|Could not resolve host[^\r\n]*")
    # Never retried, even when a download error is also present.
    set(hash_mismatch_regex
        "[Hh][Aa][Ss][Hh] mismatch|does not match expected value|SHA256 mismatch")
    if(NOT ARG_COMMAND)
        message(FATAL_ERROR "gizmosql_execute_with_download_retry: COMMAND is required")
    endif()
    if(NOT ARG_WORKING_DIRECTORY)
        set(ARG_WORKING_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}")
    endif()
    if(NOT ARG_DESCRIPTION)
        string(JOIN " " ARG_DESCRIPTION ${ARG_COMMAND})
    endif()
    _gizmosql_download_setting(GIZMOSQL_DOWNLOAD_ATTEMPTS 5 attempts)
    if(attempts LESS 1)
        set(attempts 1)
    endif()

    set(attempt 1)
    while(TRUE)
        execute_process(COMMAND ${ARG_COMMAND}
            WORKING_DIRECTORY "${ARG_WORKING_DIRECTORY}"
            RESULT_VARIABLE result
            OUTPUT_VARIABLE step_output
            ERROR_VARIABLE step_error
            ECHO_OUTPUT_VARIABLE
            ECHO_ERROR_VARIABLE)
        if(result STREQUAL "0")
            if(attempt GREATER 1)
                message(STATUS "${ARG_DESCRIPTION}: succeeded on attempt ${attempt}/${attempts}")
            endif()
            return()
        endif()

        set(combined "${step_output}\n${step_error}")
        if(combined MATCHES "${hash_mismatch_regex}")
            message(FATAL_ERROR "${ARG_DESCRIPTION}: failed (${result}) with a hash mismatch (not retried)")
        endif()
        if(NOT combined MATCHES "${download_failure_regex}")
            message(FATAL_ERROR "${ARG_DESCRIPTION}: failed (${result})")
        endif()
        string(REGEX REPLACE "[\r\n \t]+" " " download_error "${CMAKE_MATCH_0}")

        if(attempt GREATER_EQUAL attempts)
            message(FATAL_ERROR
                "  ${ARG_DESCRIPTION}: giving up after ${attempt} attempts\n"
                "  last download error: ${download_error}")
        endif()
        math(EXPR next_attempt "${attempt} + 1")
        _gizmosql_download_backoff(${next_attempt} wait)
        message(NOTICE
            "${ARG_DESCRIPTION}: attempt ${attempt}/${attempts} failed on a download: "
            "${download_error}. Retrying in ${wait} s.")
        execute_process(COMMAND "${CMAKE_COMMAND}" -E sleep "${wait}")
        set(attempt "${next_attempt}")
    endwhile()
endfunction()

cmake_policy(POP)
