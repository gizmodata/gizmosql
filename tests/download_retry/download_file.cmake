# Test driver: cmake -DURL=<url> -DDEST=<dir> [-DSHA256=<hex>] -P download_file.cmake
# Script mode sets no policies by default; use the build's own minimum.
cmake_minimum_required(VERSION 3.25)
include("${CMAKE_CURRENT_LIST_DIR}/../../cmake/RetryDownload.cmake")
if(DEFINED SHA256)
    set(sha_args SHA256 "${SHA256}")
endif()
gizmosql_download_file(NAME payload URL "${URL}" DESTINATION_DIR "${DEST}" ${sha_args}
    OUTPUT_VARIABLE downloaded)
message(STATUS "downloaded to: ${downloaded}")
