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
endfunction()

llts_add_test(test_common_and_schema tests/test_common_and_schema.cpp)
llts_add_test(test_lockfree_rings tests/test_lockfree_rings.cpp)
llts_add_test(test_golden_and_determinism tests/test_golden_and_determinism.cpp)
llts_add_test(test_concurrency_tsan tests/test_concurrency_tsan.cpp)

add_executable(test_schema_interop_dump tests/test_schema_interop_dump.cpp)
target_link_libraries(test_schema_interop_dump PRIVATE llts::core)
add_test(
    NAME test_python_interop
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/test_python_interop.py
            $<TARGET_FILE:test_schema_interop_dump>
)

# Benchmarks
add_executable(bench_phase0 benchmarks/bench_phase0.cpp)
target_link_libraries(bench_phase0 PRIVATE llts::core llts::alloc_guard)
