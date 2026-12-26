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

# Cleans up after tests that did not get to it (tests/leftovers.hpp starts it from the build directory).
add_executable(llts_test_guard tests/llts_test_guard.cpp)
target_link_libraries(llts_test_guard PRIVATE llts::core)

function(llts_add_test target_name src_file)
    add_executable(${target_name} ${src_file})
    target_include_directories(${target_name} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
    target_link_libraries(${target_name} PRIVATE llts::core llts::alloc_guard)
    add_dependencies(${target_name} llts_test_guard)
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
llts_add_test(test_md_restart tests/test_md_restart.cpp)
llts_add_test(test_shm_ipc tests/test_shm_ipc.cpp)
llts_add_test(test_fix_protocol tests/test_fix_protocol.cpp)
llts_add_test(test_session_relogin tests/test_session_relogin.cpp)
llts_add_test(test_gateway_callbacks tests/test_gateway_callbacks.cpp)
set_tests_properties(test_gateway_callbacks PROPERTIES TIMEOUT 120)
llts_add_test(test_gateway_node tests/test_gateway_node.cpp)
target_compile_definitions(test_gateway_node PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_gateway_node llts_node)
set_tests_properties(test_gateway_node PROPERTIES TIMEOUT 180)
llts_add_test(test_multi_strategy_sor tests/test_multi_strategy_sor.cpp)
llts_add_test(test_unified_risk tests/test_unified_risk.cpp)
llts_add_test(test_group_c_core tests/test_group_c_core.cpp)
llts_add_test(test_exec_reuse tests/test_exec_reuse.cpp)
llts_add_test(test_order_change_races tests/test_order_change_races.cpp)
llts_add_test(test_order_state tests/test_order_state.cpp)
llts_add_test(test_own_order_book tests/test_own_order_book.cpp)
llts_add_test(test_order_queue tests/test_order_queue.cpp)
llts_add_test(test_rate_window tests/test_rate_window.cpp)
llts_add_test(test_message_limits tests/test_message_limits.cpp)
llts_add_test(test_silence tests/test_silence.cpp)
llts_add_test(test_ha_failover tests/test_ha_failover.cpp)
llts_add_test(test_supervisor_multiprocess tests/test_supervisor_multiprocess.cpp)
target_compile_definitions(test_supervisor_multiprocess PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_supervisor_multiprocess llts_node)
set_tests_properties(test_supervisor_multiprocess PROPERTIES TIMEOUT 600)
llts_add_test(test_boot_arm_gate tests/test_boot_arm_gate.cpp)
target_compile_definitions(test_boot_arm_gate PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_boot_arm_gate llts_node)
set_tests_properties(test_boot_arm_gate PROPERTIES TIMEOUT 300)

# Phase 4 Tests
llts_add_test(test_phase4_open_loop tests/test_phase4_open_loop.cpp)
llts_add_test(test_phase4_dry_run tests/test_phase4_dry_run.cpp)
llts_add_test(test_phase4_transport_contract tests/test_phase4_transport_contract.cpp)
llts_add_test(test_phase4_microopt_equivalence tests/test_phase4_microopt_equivalence.cpp)
llts_add_test(test_phase4_node_drills tests/test_phase4_node_drills.cpp)
target_compile_definitions(test_phase4_node_drills PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_phase4_node_drills llts_node)
set_tests_properties(test_phase4_node_drills PROPERTIES TIMEOUT 600)

# Core WAL back-pressure, hybrid journaling and offline replay (unit + multi-process faults)
add_executable(test_journal_backpressure tests/test_journal_backpressure.cpp)
target_include_directories(test_journal_backpressure PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(test_journal_backpressure PRIVATE llts::core llts::alloc_guard)
target_compile_definitions(test_journal_backpressure PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_journal_backpressure llts_node llts_test_guard)
add_test(NAME test_journal_backpressure_unit COMMAND test_journal_backpressure Unit)
add_test(NAME test_journal_backpressure_node COMMAND test_journal_backpressure Node)
set_tests_properties(test_journal_backpressure_node PROPERTIES TIMEOUT 900)
if(LLTS_ENABLE_TSAN)
    set_tests_properties(test_journal_backpressure_unit test_journal_backpressure_node
                         PROPERTIES ENVIRONMENT "TSAN_OPTIONS=halt_on_error=1")
endif()

# Spec-alignment regressions for the multi-process node (RSK-06, ARC-06, ...)
llts_add_test(test_node_safety tests/test_node_safety.cpp)
target_compile_definitions(test_node_safety PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_safety llts_node)
set_tests_properties(test_node_safety PROPERTIES TIMEOUT 600)
llts_add_test(test_node_limits tests/test_node_limits.cpp)
target_compile_definitions(test_node_limits PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_limits llts_node)
set_tests_properties(test_node_limits PROPERTIES TIMEOUT 900 RESOURCE_LOCK llts_node_cluster)
llts_add_test(test_node_sessions tests/test_node_sessions.cpp)
target_compile_definitions(test_node_sessions PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_sessions llts_node)
set_tests_properties(test_node_sessions PROPERTIES TIMEOUT 900 RESOURCE_LOCK llts_node_cluster)
llts_add_test(test_node_venue_restart tests/test_node_venue_restart.cpp)
target_compile_definitions(test_node_venue_restart PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_venue_restart llts_node)
set_tests_properties(test_node_venue_restart PROPERTIES TIMEOUT 600 RESOURCE_LOCK llts_node_cluster)
llts_add_test(test_leftovers tests/test_leftovers.cpp)
target_compile_definitions(test_leftovers PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>"
                                                  LLTS_CTEST_PATH="${CMAKE_CTEST_COMMAND}")
add_dependencies(test_leftovers llts_node)
set_tests_properties(test_leftovers PROPERTIES TIMEOUT 900 RESOURCE_LOCK llts_node_cluster)
llts_add_test(test_node_paused tests/test_node_paused.cpp)
target_compile_definitions(test_node_paused PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_paused llts_node)
set_tests_properties(test_node_paused PROPERTIES TIMEOUT 900 RESOURCE_LOCK llts_node_cluster)
llts_add_test(test_node_old_prices tests/test_node_old_prices.cpp)
target_compile_definitions(test_node_old_prices PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_old_prices llts_node)
set_tests_properties(test_node_old_prices PROPERTIES TIMEOUT 900 RESOURCE_LOCK llts_node_cluster)
llts_add_test(test_node_start tests/test_node_start.cpp)
target_compile_definitions(test_node_start PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_start llts_node)
set_tests_properties(test_node_start PROPERTIES TIMEOUT 900 RESOURCE_LOCK llts_node_cluster)
llts_add_test(test_node_stop tests/test_node_stop.cpp)
target_compile_definitions(test_node_stop PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_stop llts_node)
set_tests_properties(test_node_stop PROPERTIES TIMEOUT 600 RESOURCE_LOCK llts_node_cluster)
llts_add_test(test_line_writer tests/test_line_writer.cpp)
llts_add_test(test_node_output tests/test_node_output.cpp)
target_compile_definitions(test_node_output PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_output llts_node)
set_tests_properties(test_node_output PROPERTIES TIMEOUT 300 RESOURCE_LOCK llts_node_cluster)
# Every command line here is refused before a node starts.
llts_add_test(test_node_options tests/test_node_options.cpp)
target_compile_definitions(test_node_options PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_options llts_node)
llts_add_test(test_node_strategy_stop tests/test_node_strategy_stop.cpp)
target_compile_definitions(test_node_strategy_stop PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_strategy_stop llts_node)
set_tests_properties(test_node_strategy_stop PROPERTIES TIMEOUT 600 RESOURCE_LOCK llts_node_cluster)
llts_add_test(test_node_md_restart tests/test_node_md_restart.cpp)
target_compile_definitions(test_node_md_restart PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_md_restart llts_node)
set_tests_properties(test_node_md_restart PROPERTIES TIMEOUT 600 RESOURCE_LOCK llts_node_cluster)
llts_add_test(test_node_position_diff tests/test_node_position_diff.cpp)
target_compile_definitions(test_node_position_diff PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_position_diff llts_node)
set_tests_properties(test_node_position_diff PROPERTIES TIMEOUT 600 RESOURCE_LOCK llts_node_cluster)
llts_add_test(test_node_fix_reset tests/test_node_fix_reset.cpp)
target_compile_definitions(test_node_fix_reset PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_fix_reset llts_node)
set_tests_properties(test_node_fix_reset PROPERTIES TIMEOUT 600 RESOURCE_LOCK llts_node_cluster)
llts_add_test(test_node_hw tests/test_node_hw.cpp)
target_compile_definitions(test_node_hw PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_hw llts_node)
set_tests_properties(test_node_hw PROPERTIES TIMEOUT 600)
llts_add_test(test_node_ctrl tests/test_node_ctrl.cpp)
target_compile_definitions(test_node_ctrl PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_ctrl llts_node)
set_tests_properties(test_node_ctrl PROPERTIES TIMEOUT 600)
llts_add_test(test_node_order_ids tests/test_node_order_ids.cpp)
target_compile_definitions(test_node_order_ids PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_order_ids llts_node)
set_tests_properties(test_node_order_ids PROPERTIES TIMEOUT 600)

# Phase 5 Tests (HAL, Rule Compiler, anti-double-spend protocol)
llts_add_test(test_phase5_rule_compiler tests/test_phase5_rule_compiler.cpp)
llts_add_test(test_phase5_hal_equivalence tests/test_phase5_hal_equivalence.cpp)
target_compile_definitions(test_phase5_hal_equivalence PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_phase5_hal_equivalence llts_node)
set_tests_properties(test_phase5_hal_equivalence PROPERTIES TIMEOUT 900)
llts_add_test(test_phase5_quota_protocol tests/test_phase5_quota_protocol.cpp)
set_tests_properties(test_phase5_quota_protocol PROPERTIES TIMEOUT 900)

# Phase 5 RTL (SystemVerilog + Verilator). Optional: skipped cleanly when Verilator is absent.
find_package(verilator HINTS $ENV{VERILATOR_ROOT} /opt/homebrew/share/verilator /usr/local/share/verilator QUIET)
set(LLTS_RTL_SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/rtl/llts_pkg.sv
    ${CMAKE_CURRENT_SOURCE_DIR}/rtl/axi_eth_rx_parser.sv
    ${CMAKE_CURRENT_SOURCE_DIR}/rtl/hw_trigger_cam.sv
    ${CMAKE_CURRENT_SOURCE_DIR}/rtl/hw_inline_risk_gate.sv
    ${CMAKE_CURRENT_SOURCE_DIR}/rtl/tx_template_patcher.sv
    ${CMAKE_CURRENT_SOURCE_DIR}/rtl/llts_hw_top.sv)
if(verilator_FOUND)
    message(STATUS "LLTS RTL: Verilator ${verilator_VERSION} found -> building RTL co-simulation targets")
    find_package(Threads REQUIRED)
    add_library(llts_rtl STATIC rtl/sim/verilator_device.cpp)
    target_include_directories(llts_rtl PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/rtl/sim ${CMAKE_CURRENT_SOURCE_DIR}/include)
    target_compile_features(llts_rtl PUBLIC cxx_std_23)
    # Generated model + runtime: same sanitizer instrumentation as the tests, no -W set.
    target_compile_options(llts_rtl PRIVATE -O2 -w)
    target_link_libraries(llts_rtl PUBLIC llts::sanitizers Threads::Threads)
    verilate(llts_rtl
        SOURCES ${LLTS_RTL_SOURCES}
        TOP_MODULE llts_hw_top
        PREFIX Vllts_hw_top
        TRACE_VCD
        VERILATOR_ARGS -Wall -O3 --x-assign fast --x-initial fast)

    llts_add_test(test_phase5_rtl_cosim tests/test_phase5_rtl_cosim.cpp)
    target_link_libraries(test_phase5_rtl_cosim PRIVATE llts_rtl)
    target_compile_definitions(test_phase5_rtl_cosim PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
    add_dependencies(test_phase5_rtl_cosim llts_node)
    set_tests_properties(test_phase5_rtl_cosim PROPERTIES TIMEOUT 1800)

    add_test(NAME test_phase5_rtl_lint
             COMMAND ${VERILATOR_BIN} --lint-only -Wall --top-module llts_hw_top ${LLTS_RTL_SOURCES})

    add_executable(bench_phase5_rtl benchmarks/bench_phase5_rtl.cpp)
    target_link_libraries(bench_phase5_rtl PRIVATE llts::core llts_rtl)
    target_include_directories(bench_phase5_rtl PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
else()
    message(STATUS "LLTS RTL: Verilator not found -> RTL targets skipped (brew install verilator)")
endif()

# Phase 6 Tests
llts_add_test(test_phase6_backtest tests/test_phase6_backtest.cpp)
set_tests_properties(test_phase6_backtest PROPERTIES TIMEOUT 900)

# Phase 6 chaos suite: 21 production-disaster scenarios + 4 ported to the real llts_node
# (Group C decision 8: S04N / S05N / S10N / S14N); one executable, one ctest entry.
add_executable(llts_chaos tests/chaos/chaos_suite.cpp)
target_include_directories(llts_chaos PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(llts_chaos PRIVATE llts::core llts::alloc_guard)
target_compile_definitions(llts_chaos PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(llts_chaos llts_node llts_test_guard)
if(verilator_FOUND)
    target_link_libraries(llts_chaos PRIVATE llts_rtl)
    target_compile_definitions(llts_chaos PRIVATE LLTS_CHAOS_HAVE_RTL=1)
endif()
add_test(NAME test_phase6_chaos_suite
         COMMAND llts_chaos --json ${CMAKE_CURRENT_BINARY_DIR}/chaos_summary.json
                            --md ${CMAKE_CURRENT_BINARY_DIR}/chaos_summary.md)
set_tests_properties(test_phase6_chaos_suite PROPERTIES TIMEOUT 1800 RUN_SERIAL TRUE)
if(LLTS_ENABLE_TSAN)
    set_tests_properties(test_phase6_chaos_suite PROPERTIES ENVIRONMENT "TSAN_OPTIONS=halt_on_error=1")
endif()
# Each of these boots a full llts_node cluster (~12 processes with 2 s heartbeat watchdogs).
# Two at once on a small runner (macos-15: 3 vCPU / 7 GB) under ASan/TSan starves the
# watchdogs and, for ASan, the runner itself. They still run in parallel with everything else.
set_tests_properties(test_gateway_node test_supervisor_multiprocess test_phase4_node_drills
                     test_journal_backpressure_node test_node_safety test_node_order_ids test_node_hw test_node_ctrl
                     test_boot_arm_gate
                     PROPERTIES RESOURCE_LOCK llts_node_cluster)

add_executable(test_schema_interop_dump tests/test_schema_interop_dump.cpp)
target_link_libraries(test_schema_interop_dump PRIVATE llts::core)
add_test(
    NAME test_python_interop
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/test_python_interop.py
            $<TARGET_FILE:test_schema_interop_dump>
)
# IPC-05: enforce that generated C++/Python/HAL/RTL schema bindings match schema/canonical_events.yaml.
add_test(
    NAME test_schema_codegen_check
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/scripts/codegen/gen_schema.py --check
)

# Apps
add_executable(exchange_sim_demo apps/exchange_sim_demo.cpp)
target_link_libraries(exchange_sim_demo PRIVATE llts::core llts::alloc_guard)

# Phase 6 deterministic microstructure backtester CLI
add_executable(llts_backtest apps/llts_backtest.cpp)
target_link_libraries(llts_backtest PRIVATE llts::core)

# RD user-validation: example strategies (examples/strategies) + lab runner + tests
add_executable(rd_strategy_lab examples/rd_strategy_lab.cpp)
target_include_directories(rd_strategy_lab PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(rd_strategy_lab PRIVATE llts::core)
llts_add_test(test_rd_strategies tests/test_rd_strategies.cpp)
set_tests_properties(test_rd_strategies PROPERTIES TIMEOUT 900)

# Phase 3 multi-process node: llts-supervisor + journald/telemetryd/ctrl/md-gw/ord-gw/core/strategy/exchange-sim
# R2-5: pluggable node strategies (StrategyHost, node lockstep vs backtest, registry, real node)
llts_add_test(test_node_strategies tests/test_node_strategies.cpp)
target_compile_definitions(test_node_strategies PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_node_strategies llts_node)
set_tests_properties(test_node_strategies PROPERTIES TIMEOUT 600 RESOURCE_LOCK llts_node_cluster)
llts_add_test(test_queued_strategy tests/test_queued_strategy.cpp)
target_compile_definitions(test_queued_strategy PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(test_queued_strategy llts_node)
set_tests_properties(test_queued_strategy PROPERTIES TIMEOUT 1200 RESOURCE_LOCK llts_node_cluster)
add_executable(node_vs_backtest examples/node_vs_backtest.cpp)
target_include_directories(node_vs_backtest PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(node_vs_backtest PRIVATE llts::core)

add_executable(llts_node apps/llts_node.cpp)
target_include_directories(llts_node PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(llts_node PRIVATE llts::core llts::alloc_guard)
# R2-5: compile-time strategy registry. Default apps/llts_node_strategies.hpp; point this at your
# own header (absolute path) to build llts_node with your strategies, no dlopen involved.
set(LLTS_NODE_STRATEGIES_HEADER "" CACHE STRING "Strategy registry header for llts_node (empty = built-in)")
if(LLTS_NODE_STRATEGIES_HEADER)
    target_compile_definitions(llts_node PRIVATE LLTS_NODE_STRATEGIES_HEADER="${LLTS_NODE_STRATEGIES_HEADER}")
endif()

# Benchmarks
add_executable(bench_phase0 benchmarks/bench_phase0.cpp)
target_link_libraries(bench_phase0 PRIVATE llts::core llts::alloc_guard)

add_executable(bench_journal_wal benchmarks/bench_journal_wal.cpp)
target_link_libraries(bench_journal_wal PRIVATE llts::core)

add_executable(bench_own_order_book benchmarks/bench_own_order_book.cpp)
target_link_libraries(bench_own_order_book PRIVATE llts::core)

add_executable(bench_phase1 benchmarks/bench_phase1.cpp)
target_link_libraries(bench_phase1 PRIVATE llts::core llts::alloc_guard)

add_executable(bench_phase2 benchmarks/bench_phase2.cpp)
target_link_libraries(bench_phase2 PRIVATE llts::core llts::alloc_guard)

add_executable(bench_phase3 benchmarks/bench_phase3.cpp)
target_link_libraries(bench_phase3 PRIVATE llts::core)
target_include_directories(bench_phase3 PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_definitions(bench_phase3 PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(bench_phase3 llts_node llts_test_guard)

add_executable(bench_phase5 benchmarks/bench_phase5.cpp)
target_link_libraries(bench_phase5 PRIVATE llts::core)
target_include_directories(bench_phase5 PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_definitions(bench_phase5 PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(bench_phase5 llts_node)

add_executable(bench_phase6 benchmarks/bench_phase6.cpp)
target_link_libraries(bench_phase6 PRIVATE llts::core)
target_include_directories(bench_phase6 PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_definitions(bench_phase6 PRIVATE LLTS_CHAOS_PATH="$<TARGET_FILE:llts_chaos>")
add_dependencies(bench_phase6 llts_chaos)

add_executable(bench_phase4 benchmarks/bench_phase4.cpp)
target_link_libraries(bench_phase4 PRIVATE llts::core)
target_include_directories(bench_phase4 PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_definitions(bench_phase4 PRIVATE LLTS_NODE_PATH="$<TARGET_FILE:llts_node>")
add_dependencies(bench_phase4 llts_node llts_test_guard)
