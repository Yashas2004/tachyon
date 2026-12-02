cmake_minimum_required(VERSION 3.25)

project(tachyon
    VERSION 0.1.0
    DESCRIPTION "Single-symbol limit order book and matching engine"
    LANGUAGES CXX)

# Only GCC and Clang are supported: the build relies on their warning,
# -march and sanitizer flags, and the latency target assumes Linux.
if(NOT CMAKE_CXX_COMPILER_ID MATCHES "^(GNU|Clang)$")
    message(FATAL_ERROR "tachyon requires GCC or Clang (got ${CMAKE_CXX_COMPILER_ID})")
endif()

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

list(APPEND CMAKE_MODULE_PATH "${PROJECT_SOURCE_DIR}/cmake")

# A configure without a preset and without a build type would get no
# optimization at all, which silently produces meaningless latency numbers.
# Default to Release so that mistake is impossible.
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

option(TACHYON_NATIVE_ARCH "Compile with -march=native" OFF)
option(TACHYON_WERROR "Treat compiler warnings as errors" OFF)
option(TACHYON_BUILD_TESTS "Build the GoogleTest suite" ON)
# Benchmark numbers only mean something in an optimized, uninstrumented
# build. The sanitizer presets turn this off.
option(TACHYON_BUILD_BENCHMARKS "Build the Google Benchmark suite" ON)

include(CompilerWarnings)
# Must come before any target or dependency is defined: see the module.
include(Sanitizers)

# -march=native lets the compiler use every ISA extension of the build host
# (AVX2, BMI2, LZCNT/TZCNT, ...). For an order book that matters: bit scans
# over price-level bitmaps and wide loads/compares become single instructions
# instead of library calls or multi-instruction fallbacks.
# Tradeoff: the binary may SIGILL on an older CPU. That is acceptable because
# benchmarks always run on the machine that built them. It is applied
# globally so dependencies are compiled for the same target.
if(TACHYON_NATIVE_ARCH)
    add_compile_options(-march=native)
endif()

# Core library. Static rather than shared: calls into it are direct (no PLT
# indirection, no -fPIC, no symbol interposition blocking inlining), and LTO
# can optimize across it if we enable it later.
add_library(tachyon STATIC
    src/clock.cpp
    src/order_book.cpp
    src/version.cpp)
add_library(tachyon::tachyon ALIAS tachyon)

target_include_directories(tachyon PUBLIC "${PROJECT_SOURCE_DIR}/include")
target_compile_definitions(tachyon PRIVATE
    TACHYON_VERSION_STRING="${PROJECT_VERSION}")
tachyon_set_warnings(tachyon)

# Order-flow generator (library + CLI). Built in every preset: the tests
# check its determinism and the benchmarks replay its streams.
add_subdirectory(tools/flowgen)

# Latency histogram shared by the benchmarks and the load client.
add_subdirectory(tools/benchsupport)

# Network order entry (protocol, gateway, publisher): its own library, so
# the engine above stays network-agnostic.
add_subdirectory(net)

# Load generator for the server (Phase 5 measurements and the CI smoke run).
add_subdirectory(tools/loadclient)

if(TACHYON_BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()

if(TACHYON_BUILD_BENCHMARKS)
    add_subdirectory(bench)
endif()
