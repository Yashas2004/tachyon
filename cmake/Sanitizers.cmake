# Sanitizer builds, selected with TACHYON_SANITIZER = none | asan-ubsan | tsan.
#
# The flags are added globally (add_compile_options / add_link_options), so
# they reach every target defined after this module is included, including
# GoogleTest and Google Benchmark pulled in by FetchContent. That is
# deliberate:
#   - TSan only sees memory accesses in instrumented code. Synchronization
#     inside an uninstrumented library is invisible to it and shows up as
#     false data races.
#   - ASan catches bad accesses across a library boundary only when both
#     sides are instrumented.
# This module must therefore be included before any add_subdirectory() or
# FetchContent call.
#
# Optimization: sanitized code at -O0 is very slow. -O1 runs several times
# faster while keeping stack traces accurate, and -fno-omit-frame-pointer lets
# the sanitizers' fast frame-pointer unwinder produce complete traces.

set(TACHYON_SANITIZER "none" CACHE STRING "Sanitizer build: none, asan-ubsan or tsan")
set_property(CACHE TACHYON_SANITIZER PROPERTY STRINGS none asan-ubsan tsan)

if(TACHYON_SANITIZER STREQUAL "asan-ubsan")
    # ASan and UBSan combine fine in one build.
    # -fno-sanitize-recover=all: by default UBSan prints a report and keeps
    # running, so a test containing UB would still pass. Make every report
    # fatal so UB fails the test.
    set(sanitize_flags -fsanitize=address,undefined -fno-sanitize-recover=all)
elseif(TACHYON_SANITIZER STREQUAL "tsan")
    # TSan cannot be combined with ASan (each needs its own shadow memory
    # layout and allocator), hence a separate build configuration.
    #
    # The tsan preset pins clang++. Some recent kernels (WSL2's 6.6 kernel
    # among them) use high-entropy ASLR (vm.mmap_rnd_bits > 28), which breaks
    # TSan's fixed shadow-memory layout. GCC 13's runtime then aborts with
    # "unexpected memory mapping", even during the build, because
    # gtest_discover_tests runs the test binary. Clang 18's runtime detects
    # this and re-executes itself with ASLR disabled.
    set(sanitize_flags -fsanitize=thread)
elseif(NOT TACHYON_SANITIZER STREQUAL "none")
    message(FATAL_ERROR
        "Unknown TACHYON_SANITIZER '${TACHYON_SANITIZER}' (expected none, asan-ubsan or tsan)")
endif()

if(NOT TACHYON_SANITIZER STREQUAL "none")
    message(STATUS "tachyon: sanitizer build '${TACHYON_SANITIZER}'")
    add_compile_options(${sanitize_flags} -O1 -g -fno-omit-frame-pointer)
    add_link_options(${sanitize_flags})
endif()
