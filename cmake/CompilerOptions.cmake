include_guard(GLOBAL)

add_library(llts_project_options INTERFACE)
add_library(llts::options ALIAS llts_project_options)

target_compile_features(llts_project_options INTERFACE cxx_std_23)

target_compile_options(llts_project_options INTERFACE
    -Wall
    -Wextra
    -Wpedantic
    -Wshadow
    -Wconversion
    -Wsign-conversion
    -Wnon-virtual-dtor
    -Wold-style-cast
    -Woverloaded-virtual
    -fno-exceptions
    -fno-rtti
)

if(CMAKE_BUILD_TYPE STREQUAL "Release")
    target_compile_options(llts_project_options INTERFACE
        -O3
        -DNDEBUG
    )
    if(CMAKE_SYSTEM_PROCESSOR MATCHES "arm64|aarch64")
        target_compile_options(llts_project_options INTERFACE -mcpu=native)
    elseif(CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64|AMD64")
        target_compile_options(llts_project_options INTERFACE -march=native)
    endif()
elseif(CMAKE_BUILD_TYPE STREQUAL "RelWithDebInfo")
    target_compile_options(llts_project_options INTERFACE
        -O2
        -g
        -fno-omit-frame-pointer
    )
elseif(CMAKE_BUILD_TYPE STREQUAL "TSan")
    target_compile_options(llts_project_options INTERFACE
        -O2
        -g
        -fno-omit-frame-pointer
    )
else()
    # Debug default
    target_compile_options(llts_project_options INTERFACE
        -O1
        -g
        -fno-omit-frame-pointer
    )
endif()
