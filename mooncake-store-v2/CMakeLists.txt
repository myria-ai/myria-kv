# Mooncake Store 2.0. Written fresh; see
# docs/source/design/store/mooncake-2.0/architecture.md (code organization). It
# does not link the 1.x store libraries and is added before the 1.x store
# include directory, so 1.x headers are not on its include path. The one
# exception is the 1.x side of the comparison benchmark (bench/), which links
# mooncake_store on purpose and is not part of any 2.0 library.

# Without liburing there is no 2.0 (root CMakeLists.txt enforces FATAL_ERROR
# for explicit WITH_STORE_V2=ON and falls back for WITH_STORE_V2=AUTO).
if(NOT TARGET Mooncake::liburing)
  message(WARNING "Store 2.0 not built: it needs liburing (liburing-dev)")
  return()
endif()

# What the binaries were built from (include/mooncake_v2/common/version.h), as
# 1.x's mooncake-store/CMakeLists.txt finds it: the wheel's version and the git
# commit, "-dirty" when tracked files are modified at configure time. A build
# without a usable checkout passes -DMOONCAKE_GIT_COMMIT=<sha> or the
# MOONCAKE_GIT_COMMIT environment variable.
set(MOONCAKE_V2_VERSION "")
set(_pyproject "${CMAKE_CURRENT_SOURCE_DIR}/../mooncake-wheel/pyproject.toml")
if(EXISTS "${_pyproject}")
  file(READ "${_pyproject}" _pyproject_text)
  if(_pyproject_text MATCHES "\nversion = \"([^\"]+)\"")
    set(MOONCAKE_V2_VERSION "${CMAKE_MATCH_1}")
  endif()
endif()
if(MOONCAKE_V2_VERSION STREQUAL "")
  set(MOONCAKE_V2_VERSION "unknown")
endif()
set(MOONCAKE_V2_GIT_COMMIT "${MOONCAKE_GIT_COMMIT}")
if(MOONCAKE_V2_GIT_COMMIT STREQUAL "")
  set(MOONCAKE_V2_GIT_COMMIT "$ENV{MOONCAKE_GIT_COMMIT}")
endif()
set(_dirty "")
if(MOONCAKE_V2_GIT_COMMIT STREQUAL "")
  find_package(Git QUIET)
  if(GIT_FOUND)
    # A build container may run as another user than the checkout's owner.
    get_filename_component(_root "${CMAKE_CURRENT_SOURCE_DIR}/.." ABSOLUTE)
    set(_git ${GIT_EXECUTABLE} -c safe.directory=${_root})
    execute_process(
      COMMAND ${_git} rev-parse HEAD
      WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
      OUTPUT_VARIABLE MOONCAKE_V2_GIT_COMMIT
      OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
    if(NOT MOONCAKE_V2_GIT_COMMIT STREQUAL "")
      execute_process(
        COMMAND ${_git} status --porcelain --untracked-files=no
        WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
        OUTPUT_VARIABLE _status
        RESULT_VARIABLE _status_result
        OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
      if(_status_result EQUAL 0 AND NOT _status STREQUAL "")
        set(_dirty "-dirty")
      endif()
      # Configure again when HEAD moves, so that an incremental build does not
      # keep an older commit.
      execute_process(
        COMMAND ${_git} symbolic-ref -q HEAD
        WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
        OUTPUT_VARIABLE _head_ref
        OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
      foreach(_name HEAD ${_head_ref} packed-refs)
        execute_process(
          COMMAND ${_git} rev-parse --git-path ${_name}
          WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
          OUTPUT_VARIABLE _path
          OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
        if(NOT _path STREQUAL "")
          get_filename_component(_path "${_path}" ABSOLUTE BASE_DIR
                                 "${CMAKE_CURRENT_SOURCE_DIR}")
          if(EXISTS "${_path}")
            set_property(
              DIRECTORY
              APPEND
              PROPERTY CMAKE_CONFIGURE_DEPENDS "${_path}")
          endif()
        endif()
      endforeach()
    endif()
  endif()
endif()
if(MOONCAKE_V2_GIT_COMMIT STREQUAL "")
  set(MOONCAKE_V2_GIT_COMMIT "unknown")
  set(_short "unknown")
else()
  string(SUBSTRING "${MOONCAKE_V2_GIT_COMMIT}" 0 12 _short)
endif()
string(APPEND MOONCAKE_V2_GIT_COMMIT "${_dirty}")
string(APPEND _short "${_dirty}")
set(MOONCAKE_V2_DISPLAY_VERSION "${MOONCAKE_V2_VERSION} (git: ${_short})")
message(STATUS "Store 2.0: ${MOONCAKE_V2_DISPLAY_VERSION}")
configure_file(src/common/version.cpp.in
               ${CMAKE_CURRENT_BINARY_DIR}/generated/version.cpp @ONLY)

add_library(
  mooncake_store_v2_common STATIC
  src/common/crc32c.cpp src/common/error_code.cpp src/common/metrics_server.cpp
  src/common/prometheus.cpp ${CMAKE_CURRENT_BINARY_DIR}/generated/version.cpp)
target_include_directories(mooncake_store_v2_common
                           PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(
  mooncake_store_v2_common
  PUBLIC yalantinglibs::yalantinglibs
  PRIVATE glog::glog)

add_library(
  mooncake_store_v2_local_engine STATIC
  src/local_engine/bucket_format.cpp
  src/local_engine/bucket_local_engine.cpp
  src/local_engine/local_engine.cpp
  src/local_engine/memory_local_engine.cpp
  src/local_engine/io_scheduler.cpp
  src/local_engine/ring.cpp
  src/local_engine/access_file.cpp)
target_include_directories(
  mooncake_store_v2_local_engine
  PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
  PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(
  mooncake_store_v2_local_engine
  PUBLIC mooncake_store_v2_common
  PRIVATE Mooncake::liburing)

# master-router (master-router.md): where the masters are. No TE: a static
# library for the 2.0 binaries (which link asio_shared), and a shared one
# exporting only its C ABI for other languages (dlopen).
set(ASIO_IMPL_SOURCE ${PROJECT_SOURCE_DIR}/mooncake-common/src/asio_impl.cpp)
add_library(
  mooncake_store_v2_master_router STATIC
  src/master_router/etcd_watch.cpp src/master_router/master_router.cpp
  src/master_router/vnode_table.cpp)
target_include_directories(
  mooncake_store_v2_master_router
  PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
  PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(
  mooncake_store_v2_master_router
  PUBLIC mooncake_store_v2_common
  PRIVATE glog::glog)
set_target_properties(mooncake_store_v2_master_router
                      PROPERTIES POSITION_INDEPENDENT_CODE ON)
set_target_properties(mooncake_store_v2_common
                      PROPERTIES POSITION_INDEPENDENT_CODE ON)
# asio's implementation in it (hidden): no libasio.so to ship with it.
add_library(mooncake_master_router SHARED src/master_router/c_api.cpp
                                          ${ASIO_IMPL_SOURCE})
target_link_libraries(
  mooncake_master_router PRIVATE mooncake_store_v2_master_router glog::glog
                                 pthread)
target_include_directories(mooncake_master_router
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
set_target_properties(
  mooncake_master_router
  PROPERTIES
    C_VISIBILITY_PRESET hidden
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON
    LINK_FLAGS
    "-Wl,--exclude-libs,ALL -Wl,--version-script=${CMAKE_CURRENT_SOURCE_DIR}/src/master_router/exports.map"
    LINK_DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/src/master_router/exports.map)

# The planning tool: plans, checks and publishes vnode tables.
add_executable(mooncake_vnode_table src/master_router/vnode_table_main.cpp)
target_include_directories(mooncake_vnode_table
                           PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(
  mooncake_vnode_table PRIVATE mooncake_store_v2_master_router asio_shared
                               glog::glog gflags pthread)

# The memory engine registers its segment with the transfer engine.
if(TARGET transfer_engine)
  add_library(
    mooncake_store_v2_memory_engine STATIC
    src/memory_engine/memory_engine.cpp src/memory_engine/metrics.cpp
    src/memory_engine/segment_files.cpp src/memory_engine/segment_host.cpp)
  target_include_directories(
    mooncake_store_v2_memory_engine
    PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
    PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
  target_link_libraries(
    mooncake_store_v2_memory_engine
    PUBLIC mooncake_store_v2_common
    PRIVATE transfer_engine glog::glog numa)

  add_executable(mooncake_memory_engine_v2
                 src/memory_engine/memory_engine_main.cpp)
  target_link_libraries(
    mooncake_memory_engine_v2 PRIVATE mooncake_store_v2_memory_engine
                                      transfer_engine glog::glog gflags pthread)

  # Today's master over its own protocol (no 1.x link); TE only for its host
  # name helpers.
  add_library(mooncake_store_v2_legacy_master STATIC
              src/legacy_master/master_client.cpp)
  target_include_directories(
    mooncake_store_v2_legacy_master
    PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
    PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
  target_link_libraries(
    mooncake_store_v2_legacy_master
    PUBLIC mooncake_store_v2_common
    PRIVATE transfer_engine glog::glog)

  add_library(
    mooncake_store_v2_real_client STATIC
    src/real_client/client_metrics.cpp
    src/real_client/command_line.cpp
    src/real_client/data_path.cpp
    src/real_client/data_path_ec.cpp
    src/real_client/disk_tier.cpp
    src/real_client/dummy_service.cpp
    src/real_client/ec_agent.cpp
    src/real_client/ipc_server.cpp
    src/real_client/memory_segment_host.cpp
    src/real_client/master_session.cpp
    src/real_client/peer_clock.cpp
    src/real_client/real_client.cpp
    src/real_client/remote_read.cpp
    src/real_client/reserved_keys.cpp
    src/real_client/runtime.cpp
    src/real_client/shm_registry.cpp
    src/real_client/staging_pool.cpp)
  target_include_directories(
    mooncake_store_v2_real_client
    PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
    PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
  target_link_libraries(
    mooncake_store_v2_real_client
    PUBLIC mooncake_store_v2_legacy_master mooncake_store_v2_memory_engine
           mooncake_store_v2_local_engine mooncake_store_v2_master_router
    PRIVATE transfer_engine glog::glog gflags)

  add_executable(mooncake_client_v2 src/real_client/real_client_main.cpp)
  target_link_libraries(
    mooncake_client_v2 PRIVATE mooncake_store_v2_real_client transfer_engine
                               glog::glog gflags pthread)
else()
  message(STATUS "Store 2.0: no memory engine or real client without WITH_TE")
endif()

if(NOT SKBUILD)
  install(TARGETS mooncake_master_router LIBRARY DESTINATION lib)
  install(
    FILES include/mooncake_v2/master_router/mooncake_master_router.h
    DESTINATION include/mooncake_v2/master_router)
  install(TARGETS mooncake_vnode_table RUNTIME DESTINATION bin)
  if(TARGET mooncake_memory_engine_v2)
    install(TARGETS mooncake_memory_engine_v2 RUNTIME DESTINATION bin)
  endif()
  if(TARGET mooncake_client_v2)
    install(TARGETS mooncake_client_v2 RUNTIME DESTINATION bin)
  endif()
endif()

if(BUILD_UNIT_TESTS)
  add_executable(
    store_v2_local_engine_test
    tests/io_scheduler_test.cpp tests/local_engine_conformance_test.cpp
    tests/bucket_local_engine_test.cpp tests/sharded_index_test.cpp
    tests/minute_order_test.cpp tests/access_file_test.cpp)
  target_include_directories(store_v2_local_engine_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
  target_link_libraries(
    store_v2_local_engine_test PRIVATE mooncake_store_v2_local_engine gtest
                                       gtest_main pthread)
  add_test(NAME store_v2_local_engine_test COMMAND store_v2_local_engine_test)

  add_executable(store_v2_master_router_test tests/master_router_test.cpp)
  target_include_directories(store_v2_master_router_test
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
  target_link_libraries(
    store_v2_master_router_test
    PRIVATE mooncake_store_v2_master_router mooncake_master_router asio_shared
            gtest gtest_main pthread)
  add_test(NAME store_v2_master_router_test COMMAND store_v2_master_router_test)

  if(TARGET mooncake_store_v2_memory_engine)
    add_executable(
      store_v2_memory_engine_test
      tests/memory_engine_test.cpp tests/metrics_test.cpp
      tests/segment_host_test.cpp)
    target_link_libraries(
      store_v2_memory_engine_test
      PRIVATE mooncake_store_v2_memory_engine
              transfer_engine
              glog::glog
              numa
              gtest
              gtest_main
              pthread)
    add_test(NAME store_v2_memory_engine_test
             COMMAND store_v2_memory_engine_test)

    add_executable(
      store_v2_real_client_test
      tests/command_line_test.cpp tests/legacy_master_test.cpp
      tests/peer_clock_test.cpp tests/real_client_data_test.cpp
      tests/real_client_ec_test.cpp tests/real_client_test.cpp)
    target_include_directories(store_v2_real_client_test
                               PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    target_link_libraries(
      store_v2_real_client_test
      PRIVATE mooncake_store_v2_real_client
              transfer_engine
              glog::glog
              gflags
              gtest
              gtest_main
              pthread)
    add_test(NAME store_v2_real_client_test COMMAND store_v2_real_client_test)
  endif()
endif()

if(BUILD_BENCHMARK)
  if(TARGET mooncake_store_v2_memory_engine)
    add_executable(store_v2_memory_engine_client_check
                   bench/memory_engine_client_check.cpp)
    target_link_libraries(store_v2_memory_engine_client_check
                          PRIVATE mooncake_store_v2_memory_engine pthread)
    add_executable(store_v2_memory_engine_rdma_check
                   bench/memory_engine_rdma_check.cpp)
    target_link_libraries(
      store_v2_memory_engine_rdma_check
      PRIVATE mooncake_store_v2_memory_engine transfer_engine glog::glog numa
              pthread)
  endif()
  add_executable(store_v2_local_engine_bench bench/local_engine_bench.cpp)
  target_link_libraries(store_v2_local_engine_bench
                        PRIVATE mooncake_store_v2_local_engine pthread)
  add_executable(store_v2_local_engine_lru_sim bench/local_engine_lru_sim.cpp)
  target_include_directories(store_v2_local_engine_lru_sim
                             PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
  target_link_libraries(store_v2_local_engine_lru_sim
                        PRIVATE mooncake_store_v2_local_engine pthread)
  if(WITH_STORE)
    add_executable(store_v1_bucket_backend_bench
                   bench/bucket_backend_v1_bench.cpp)
    target_link_libraries(
      store_v1_bucket_backend_bench PRIVATE mooncake_store transfer_engine
                                            glog::glog pthread)
  endif()
endif()
