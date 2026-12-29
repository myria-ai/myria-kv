project(MooncakeStore VERSION 2.0.0)

set(MOONCAKE_STORE_INCLUDE_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/include")

# Extract version components for C++ usage
set(MOONCAKE_STORE_VERSION ${PROJECT_VERSION})

# Read display version from mooncake-wheel/pyproject.toml
set(PYPROJECT_TOML_PATH "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-wheel/pyproject.toml")
if(EXISTS "${PYPROJECT_TOML_PATH}")
    file(READ "${PYPROJECT_TOML_PATH}" PYPROJECT_CONTENT)
    string(REGEX MATCH "version = \"([^\"]+)\"" _ "${PYPROJECT_CONTENT}")
    set(MOONCAKE_DISPLAY_VERSION_BASE "${CMAKE_MATCH_1}")
endif()
if(NOT MOONCAKE_DISPLAY_VERSION_BASE)
    message(WARNING "Could not read display version from ${PYPROJECT_TOML_PATH}; falling back to MOONCAKE_STORE_VERSION")
    set(MOONCAKE_DISPLAY_VERSION_BASE "${MOONCAKE_STORE_VERSION}")
endif()

# Git commit of the source tree, embedded in mooncake_master, mooncake_client
# and the store Python module (--version, the startup log and
# store.__git_commit__). A build without a usable git checkout can pass it in
# with -DMOONCAKE_GIT_COMMIT=<sha> or the MOONCAKE_GIT_COMMIT environment
# variable.
if("${MOONCAKE_GIT_COMMIT}" STREQUAL "" AND NOT "$ENV{MOONCAKE_GIT_COMMIT}" STREQUAL "")
    set(MOONCAKE_GIT_COMMIT "$ENV{MOONCAKE_GIT_COMMIT}")
endif()
set(MOONCAKE_GIT_DIRTY "")
if("${MOONCAKE_GIT_COMMIT}" STREQUAL "")
    find_package(Git QUIET)
    if(GIT_FOUND)
        # A build container may run as a different user than the checkout's
        # owner, which git refuses unless the directory is marked safe.
        get_filename_component(MOONCAKE_SOURCE_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/.." ABSOLUTE)
        set(MOONCAKE_GIT ${GIT_EXECUTABLE} -c safe.directory=${MOONCAKE_SOURCE_ROOT})
        execute_process(
            COMMAND ${MOONCAKE_GIT} rev-parse HEAD
            WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
            OUTPUT_VARIABLE MOONCAKE_GIT_COMMIT
            OUTPUT_STRIP_TRAILING_WHITESPACE
            ERROR_QUIET
        )
        if(NOT "${MOONCAKE_GIT_COMMIT}" STREQUAL "")
            # Tracked files modified at configure time.
            execute_process(
                COMMAND ${MOONCAKE_GIT} status --porcelain --untracked-files=no
                WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
                OUTPUT_VARIABLE MOONCAKE_GIT_STATUS
                RESULT_VARIABLE MOONCAKE_GIT_STATUS_RESULT
                OUTPUT_STRIP_TRAILING_WHITESPACE
                ERROR_QUIET
            )
            if(MOONCAKE_GIT_STATUS_RESULT EQUAL 0 AND NOT "${MOONCAKE_GIT_STATUS}" STREQUAL "")
                set(MOONCAKE_GIT_DIRTY "-dirty")
            endif()
            # Configure again when HEAD moves, so an incremental build does
            # not keep reporting an older commit.
            execute_process(
                COMMAND ${MOONCAKE_GIT} symbolic-ref -q HEAD
                WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
                OUTPUT_VARIABLE MOONCAKE_GIT_HEAD_REF
                OUTPUT_STRIP_TRAILING_WHITESPACE
                ERROR_QUIET
            )
            foreach(MOONCAKE_GIT_PATH_NAME HEAD ${MOONCAKE_GIT_HEAD_REF} packed-refs)
                execute_process(
                    COMMAND ${MOONCAKE_GIT} rev-parse --git-path ${MOONCAKE_GIT_PATH_NAME}
                    WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
                    OUTPUT_VARIABLE MOONCAKE_GIT_PATH
                    OUTPUT_STRIP_TRAILING_WHITESPACE
                    ERROR_QUIET
                )
                if(NOT "${MOONCAKE_GIT_PATH}" STREQUAL "")
                    get_filename_component(MOONCAKE_GIT_PATH "${MOONCAKE_GIT_PATH}" ABSOLUTE
                                           BASE_DIR "${CMAKE_CURRENT_SOURCE_DIR}")
                    if(EXISTS "${MOONCAKE_GIT_PATH}")
                        set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${MOONCAKE_GIT_PATH}")
                    endif()
                endif()
            endforeach()
        endif()
    endif()
endif()
if("${MOONCAKE_GIT_COMMIT}" STREQUAL "")
    set(MOONCAKE_GIT_COMMIT "unknown")
endif()
if(MOONCAKE_GIT_COMMIT STREQUAL "unknown")
    set(GIT_SHORT_HASH "unknown")
else()
    string(SUBSTRING "${MOONCAKE_GIT_COMMIT}" 0 12 GIT_SHORT_HASH)
endif()
string(APPEND MOONCAKE_GIT_COMMIT "${MOONCAKE_GIT_DIRTY}")
string(APPEND GIT_SHORT_HASH "${MOONCAKE_GIT_DIRTY}")
message(STATUS "Mooncake git commit: ${MOONCAKE_GIT_COMMIT}")
set(MOONCAKE_DISPLAY_VERSION "${MOONCAKE_DISPLAY_VERSION_BASE} (git: ${GIT_SHORT_HASH})")

configure_file(include/version.h.in include/version.h @ONLY)

if (STORE_USE_ETCD)
    set(ETCD_WRAPPER_INCLUDE ${CMAKE_CURRENT_BINARY_DIR}/../mooncake-common/etcd/)
    set(ETCD_WRAPPER_LIB ${CMAKE_CURRENT_BINARY_DIR}/../mooncake-common/etcd/libetcd_wrapper.so)
endif()

if (STORE_USE_K8S_LEASE)
    set(K8S_LEASE_WRAPPER_INCLUDE ${CMAKE_CURRENT_BINARY_DIR}/../mooncake-common/k8s-lease/)
    set(K8S_LEASE_WRAPPER_LIB ${CMAKE_CURRENT_BINARY_DIR}/../mooncake-common/k8s-lease/libk8s_lease_wrapper.so)
endif()

if(TARGET Mooncake::liburing)
  message(STATUS "io_uring: Enabled for mooncake_store")
else()
  message(STATUS "io_uring: Disabled (liburing not found)")
endif()

if(STORE_USE_REDIS)
  message(STATUS "Redis HA backend: Enabled")
endif()

if (NOT STORE_USE_ETCD AND NOT STORE_USE_REDIS AND NOT STORE_USE_K8S_LEASE)
    message(STATUS "Store HA backends are disabled")
endif()

# Add subdirectories
add_subdirectory(src)

if (STORE_USE_ETCD)
    add_subdirectory(tools)
endif()

if (BUILD_UNIT_TESTS)
    add_subdirectory(tests)
endif()

if (BUILD_BENCHMARK)
    add_subdirectory(benchmarks)
endif()
