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
    order_book_fuzz_test.cpp
    order_book_test.cpp
    order_id_map_test.cpp
    order_pool_test.cpp
    pipeline_messages_test.cpp
    pipeline_test.cpp
    spsc_ring_stress_test.cpp
    spsc_ring_test.cpp)
target_link_libraries(tachyon_tests PRIVATE
    tachyon::tachyon
    tachyon::flowgen
    GTest::gtest_main)
tachyon_set_warnings(tachyon_tests)

# Items per SPSC ring stress case. 100M in optimized builds. Sanitizers slow
# the two threads' handoffs by roughly 5x (ASan) to 30x (TSan), so they get
# fewer items, chosen so the whole suite stays under ~10 s per preset. The
# TACHYON_SPSC_ITEMS environment variable overrides this at run time.
if(TACHYON_SANITIZER STREQUAL "tsan")
    set(spsc_stress_items 2000000)
elseif(TACHYON_SANITIZER STREQUAL "asan-ubsan")
    set(spsc_stress_items 12000000)
else()
    set(spsc_stress_items 100000000)
endif()
# Commands per pipeline equivalence case, scaled the same way. The
# TACHYON_PIPELINE_COMMANDS environment variable overrides this.
if(TACHYON_SANITIZER STREQUAL "tsan")
    set(pipeline_test_commands 50000)
elseif(TACHYON_SANITIZER STREQUAL "asan-ubsan")
    set(pipeline_test_commands 100000)
else()
    set(pipeline_test_commands 1000000)
endif()
target_compile_definitions(tachyon_tests PRIVATE
    TACHYON_SPSC_STRESS_ITEMS=${spsc_stress_items}
    TACHYON_PIPELINE_TEST_COMMANDS=${pipeline_test_commands})

# Registers each TEST() as its own ctest entry, so failures are reported per
# test and `ctest -R` can select individual cases.
gtest_discover_tests(tachyon_tests)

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
        GTest::gtest_main)
    tachyon_set_warnings(tachyon_alloc_tests)
    gtest_discover_tests(tachyon_alloc_tests)
endif()
