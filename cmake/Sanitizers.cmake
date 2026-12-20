include_guard(GLOBAL)

option(LLTS_ENABLE_ASAN "Enable AddressSanitizer and UndefinedBehaviorSanitizer (auto-enabled in Debug)" OFF)
option(LLTS_ENABLE_TSAN "Enable ThreadSanitizer (auto-enabled in TSan build type)" OFF)

if(CMAKE_BUILD_TYPE STREQUAL "TSan")
    set(LLTS_ENABLE_TSAN ON CACHE BOOL "" FORCE)
    set(LLTS_ENABLE_ASAN OFF CACHE BOOL "" FORCE)
elseif(CMAKE_BUILD_TYPE STREQUAL "Debug" AND NOT LLTS_ENABLE_TSAN)
    set(LLTS_ENABLE_ASAN ON)
endif()

if(LLTS_ENABLE_ASAN AND LLTS_ENABLE_TSAN)
    message(FATAL_ERROR "LLTS_ENABLE_ASAN and LLTS_ENABLE_TSAN are mutually exclusive.")
endif()

# Sanitizer flags alone (no warning set) for third-party / generated code such as the
# Verilator model, so every object in a test binary is instrumented the same way.
add_library(llts_sanitizer_flags INTERFACE)
add_library(llts::sanitizers ALIAS llts_sanitizer_flags)
target_link_libraries(llts_project_options INTERFACE llts_sanitizer_flags)

if(LLTS_ENABLE_ASAN)
    message(STATUS "LLTS Sanitizers: AddressSanitizer + UndefinedBehaviorSanitizer")
    target_compile_options(llts_sanitizer_flags INTERFACE
        -fsanitize=address,undefined
        -fno-sanitize-recover=all
    )
    target_link_options(llts_sanitizer_flags INTERFACE
        -fsanitize=address,undefined
    )
elseif(LLTS_ENABLE_TSAN)
    message(STATUS "LLTS Sanitizers: ThreadSanitizer")
    target_compile_options(llts_sanitizer_flags INTERFACE
        -fsanitize=thread
    )
    target_link_options(llts_sanitizer_flags INTERFACE
        -fsanitize=thread
    )
else()
    message(STATUS "LLTS Sanitizers: OFF")
endif()
