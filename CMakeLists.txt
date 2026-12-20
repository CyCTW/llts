cmake_minimum_required(VERSION 3.24)
project(llts VERSION 0.1.0 LANGUAGES CXX)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE "Debug" CACHE STRING "Build type (Debug, TSan, Release, RelWithDebInfo)" FORCE)
endif()

include(cmake/CompilerOptions.cmake)
include(cmake/Sanitizers.cmake)

# Header-only core library
add_library(llts_core INTERFACE)
add_library(llts::core ALIAS llts_core)
target_include_directories(llts_core INTERFACE
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_link_libraries(llts_core INTERFACE llts::options)

# Global operator new/delete AllocationGuard library
add_library(llts_alloc_guard STATIC
    src/allocation_guard.cpp
)
add_library(llts::alloc_guard ALIAS llts_alloc_guard)
target_link_libraries(llts_alloc_guard PUBLIC llts::core)

# Tests
enable_testing()
find_package(Python3 REQUIRED COMPONENTS Interpreter)

function(llts_add_test target_name src_file)
    add_executable(${target_name} ${src_file})
    target_include_directories(${target_name} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
    target_link_libraries(${target_name} PRIVATE llts::core llts::alloc_guard)
    add_test(NAME ${target_name} COMMAND ${target_name})
    if(LLTS_ENABLE_TSAN)
        # Make any TSan report fail the test instead of only printing a warning.
        set_tests_properties(${target_name} PROPERTIES ENVIRONMENT "TSAN_OPTIONS=halt_on_error=1")
    endif()
endfunction()

llts_add_test(test_common_and_schema tests/test_common_and_schema.cpp)
llts_add_test(test_lockfree_rings tests/test_lockfree_rings.cpp)
llts_add_test(test_golden_and_determinism tests/test_golden_and_determinism.cpp)
llts_add_test(test_concurrency_tsan tests/test_concurrency_tsan.cpp)

# Phase 1 Tests
llts_add_test(test_codecs_fuzz tests/test_codecs_fuzz.cpp)
llts_add_test(test_l3_order_book tests/test_l3_order_book.cpp)
llts_add_test(test_oms_and_exchange tests/test_oms_and_exchange.cpp)
llts_add_test(test_pipeline_replay_and_sockets tests/test_pipeline_replay_and_sockets.cpp)

# Phase 2 Tests
llts_add_test(test_risk_and_kill_switch tests/test_risk_and_kill_switch.cpp)
llts_add_test(test_control_plane_rcu tests/test_control_plane_rcu.cpp)
llts_add_test(test_persistence_and_gap_recovery tests/test_persistence_and_gap_recovery.cpp)
llts_add_test(test_crash_recovery_reconcile tests/test_crash_recovery_reconcile.cpp)

# Phase 3 Tests
llts_add_test(test_ab_arbiter tests/test_ab_arbiter.cpp)
llts_add_test(test_shm_ipc tests/test_shm_ipc.cpp)
llts_add_test(test_fix_protocol tests/test_fix_protocol.cpp)
llts_add_test(test_multi_strategy_sor tests/test_multi_strategy_sor.cpp)
llts_add_test(test_ha_failover tests/test_ha_failover.cpp)
llts_add_test(test_supervisor_multiprocess tests/test_supervisor_multiprocess.cpp)
target_compile_definitions(test_supervisor_multiprocess PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_supervisor_multiprocess llts_node)
set_tests_properties(test_supervisor_multiprocess PROPERTIES TIMEOUT 600)

# Phase 4 Tests
llts_add_test(test_phase4_open_loop tests/test_phase4_open_loop.cpp)
llts_add_test(test_phase4_dry_run tests/test_phase4_dry_run.cpp)
llts_add_test(test_phase4_transport_contract tests/test_phase4_transport_contract.cpp)
llts_add_test(test_phase4_microopt_equivalence tests/test_phase4_microopt_equivalence.cpp)
llts_add_test(test_phase4_node_drills tests/test_phase4_node_drills.cpp)
target_compile_definitions(test_phase4_node_drills PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_phase4_node_drills llts_node)
set_tests_properties(test_phase4_node_drills PROPERTIES TIMEOUT 600)

add_executable(test_schema_interop_dump tests/test_schema_interop_dump.cpp)
target_link_libraries(test_schema_interop_dump PRIVATE llts::core)
add_test(
    NAME test_python_interop
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/test_python_interop.py
            $<TARGET_FILE:test_schema_interop_dump>
)

# Apps
add_executable(exchange_sim_demo apps/exchange_sim_demo.cpp)
target_link_libraries(exchange_sim_demo PRIVATE llts::core llts::alloc_guard)

# Phase 3 multi-process node: llts-supervisor + journald/telemetryd/ctrl/md-gw/ord-gw/core/strategy/exchange-sim
add_executable(llts_node apps/llts_node.cpp)
target_link_libraries(llts_node PRIVATE llts::core)

# Benchmarks
add_executable(bench_phase0 benchmarks/bench_phase0.cpp)
target_link_libraries(bench_phase0 PRIVATE llts::core llts::alloc_guard)

add_executable(bench_phase1 benchmarks/bench_phase1.cpp)
target_link_libraries(bench_phase1 PRIVATE llts::core llts::alloc_guard)

add_executable(bench_phase2 benchmarks/bench_phase2.cpp)
target_link_libraries(bench_phase2 PRIVATE llts::core llts::alloc_guard)

add_executable(bench_phase3 benchmarks/bench_phase3.cpp)
target_link_libraries(bench_phase3 PRIVATE llts::core)
target_include_directories(bench_phase3 PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_definitions(bench_phase3 PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(bench_phase3 llts_node)

add_executable(bench_phase4 benchmarks/bench_phase4.cpp)
target_link_libraries(bench_phase4 PRIVATE llts::core)
target_compile_definitions(bench_phase4 PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(bench_phase4 llts_node)
