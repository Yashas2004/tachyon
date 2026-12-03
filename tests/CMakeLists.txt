include(FetchContent)

# GoogleTest, pinned to a release tarball plus its SHA256. A tarball download
# is reproducible and much faster than a git clone. SYSTEM marks gtest's
# headers as system headers so our strict warning set doesn't fire inside
# them.
FetchContent_Declare(googletest
    URL https://github.com/google/googletest/archive/refs/tags/v1.18.0.tar.gz
    URL_HASH SHA256=6e3191c1455468b3fc35a417fb565c1c5071aee1b7e7f85e30cf48a98d37d8b5
    SYSTEM)

set(INSTALL_GTEST OFF)
# gMock isn't used yet. Skipping it saves build time in every preset.
set(BUILD_GMOCK OFF)
FetchContent_MakeAvailable(googletest)

include(GoogleTest)

add_executable(tachyon_tests
    cpu_test.cpp
    flowgen_test.cpp
    latency_histogram_test.cpp
    net_deadlock_test.cpp
    net_flow_control_test.cpp
    net_framing_fuzz_test.cpp
    net_gateway_test.cpp
    net_integration_test.cpp
    net_publisher_test.cpp
    net_server_test.cpp
    net_shard_test.cpp
    net_protocol_test.cpp
    order_book_fuzz_test.cpp
    order_book_test.cpp
    order_id_map_test.cpp
    order_pool_test.cpp
    pipeline_messages_test.cpp
    pipeline_test.cpp
    spsc_ring_test.cpp
    tsc_clock_test.cpp)
target_link_libraries(tachyon_tests PRIVATE
    tachyon::tachyon
    tachyon::bench_support
    tachyon::flowgen
    tachyon::net
    GTest::gtest_main)
tachyon_set_warnings(tachyon_tests)

# Registers each TEST() as its own ctest entry, so failures are reported per
# test and `ctest -R` can select individual cases.
gtest_discover_tests(tachyon_tests)

# Long concurrency tests: two or three threads moving millions of items,
# checked item by item. They take most of each preset's test time, so they
# live in their own executable with the ctest label "stress":
#
#   ctest --preset <preset> -LE stress   quick local loop, skips them
#   ctest --preset <preset>              everything: CI and the commit gate
#
# A label on the executable rather than a per-test filter list means a new
# stress test only has to be added here to be labelled.
add_executable(tachyon_stress_tests
    net_loopback_stress_test.cpp
    pipeline_stress_test.cpp
    spsc_ring_stress_test.cpp)
target_link_libraries(tachyon_stress_tests PRIVATE
    tachyon::tachyon
    tachyon::flowgen
    tachyon::net
    GTest::gtest_main)
tachyon_set_warnings(tachyon_stress_tests)

# Work per stress case. Sanitizers slow the threads' handoffs by roughly 5x
# (ASan) to 30x (TSan), so they get less work, chosen so each sanitizer
# preset's whole suite stays within ~30 s (measured: ~25 s on WSL2, of which
# these tests are about half). Environment variables override at run time:
# TACHYON_SPSC_ITEMS, TACHYON_PIPELINE_COMMANDS and TACHYON_NET_COMMANDS.
if(TACHYON_SANITIZER STREQUAL "tsan")
    set(spsc_stress_items 2000000)
    set(pipeline_test_commands 50000)
    set(net_test_commands 20000)
elseif(TACHYON_SANITIZER STREQUAL "asan-ubsan")
    set(spsc_stress_items 12000000)
    set(pipeline_test_commands 100000)
    set(net_test_commands 50000)
else()
    set(spsc_stress_items 100000000)
    set(pipeline_test_commands 1000000)
    set(net_test_commands 200000)
endif()
target_compile_definitions(tachyon_stress_tests PRIVATE
    TACHYON_SPSC_STRESS_ITEMS=${spsc_stress_items}
    TACHYON_PIPELINE_TEST_COMMANDS=${pipeline_test_commands}
    TACHYON_NET_TEST_COMMANDS=${net_test_commands})

gtest_discover_tests(tachyon_stress_tests
    PROPERTIES LABELS stress)

# Separate executable: it replaces the global operator new/delete with
# counting versions, which must not apply to the main test binary.
#
# Not built under TSan: Clang's static TSan runtime links its own
# operator new/delete as a whole archive, so replacing them is a duplicate
# symbol error. The test is single-threaded, so TSan would have nothing to
# check in it anyway. It runs in release (the optimized code that ships) and
# under ASan+UBSan.
if(NOT TACHYON_SANITIZER STREQUAL "tsan")
    add_executable(tachyon_alloc_tests
        alloc_test.cpp)
    target_link_libraries(tachyon_alloc_tests PRIVATE
        tachyon::tachyon
        tachyon::flowgen
        tachyon::net
        GTest::gtest_main)
    tachyon_set_warnings(tachyon_alloc_tests)
    gtest_discover_tests(tachyon_alloc_tests)
endif()
