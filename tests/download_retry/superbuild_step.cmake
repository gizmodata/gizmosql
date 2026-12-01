# Test driver: runs fake_step.cmake through gizmosql_execute_with_download_retry.
#   cmake -DSTEP_MODE=<mode> -DFAILURES=<n> -DCOUNTER=<file> -P superbuild_step.cmake
include("${CMAKE_CURRENT_LIST_DIR}/../../cmake/RetryDownload.cmake")
gizmosql_execute_with_download_retry(DESCRIPTION "fake superbuild (${STEP_MODE})"
    COMMAND "${CMAKE_COMMAND}" -DSTEP_MODE=${STEP_MODE} -DFAILURES=${FAILURES} -DCOUNTER=${COUNTER}
            -P "${CMAKE_CURRENT_LIST_DIR}/fake_step.cmake")
message(STATUS "fake superbuild finished")
