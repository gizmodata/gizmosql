# Test driver: a real ExternalProject superbuild, driven the way the root
# CMakeLists.txt drives Arrow, DuckDB and the rest, so the retry wrapper is
# tested against the output CMake and git really print.
#   cmake -DWORK=<dir> -DKIND=url|git -DSOURCE=<url> [-DSHA256=<hex>] -P real_superbuild.cmake
# Script mode sets no policies by default; use the build's own minimum.
cmake_minimum_required(VERSION 3.25)
include("${CMAKE_CURRENT_LIST_DIR}/../../cmake/RetryDownload.cmake")

if(KIND STREQUAL "git")
    set(source_args "GIT_REPOSITORY \"${SOURCE}\"\n    GIT_TAG main\n    GIT_SHALLOW TRUE")
else()
    set(source_args "URL \"${SOURCE}\"\n    DOWNLOAD_NO_EXTRACT TRUE")
    if(SHA256)
        string(APPEND source_args "\n    URL_HASH SHA256=${SHA256}")
    endif()
endif()

file(REMOVE_RECURSE "${WORK}")
file(MAKE_DIRECTORY "${WORK}")
file(WRITE "${WORK}/CMakeLists.txt" "cmake_minimum_required(VERSION 3.25)
project(fake_superbuild NONE)
include(ExternalProject)
ExternalProject_Add(fake_project
    ${source_args}
    PREFIX \"${WORK}/ep\"
    CONFIGURE_COMMAND \"\"
    BUILD_COMMAND \"\"
    INSTALL_COMMAND \"\"
)
")
execute_process(COMMAND "${CMAKE_COMMAND}" .
    WORKING_DIRECTORY "${WORK}"
    COMMAND_ERROR_IS_FATAL ANY)
gizmosql_execute_with_download_retry(DESCRIPTION "fake ${KIND} superbuild"
    COMMAND "${CMAKE_COMMAND}" --build .
    WORKING_DIRECTORY "${WORK}")
message(STATUS "fake ${KIND} superbuild finished")
