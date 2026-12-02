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
    order_book_fuzz_test.cpp
    order_book_test.cpp
    order_id_map_test.cpp
    order_pool_test.cpp)
target_link_libraries(tachyon_tests PRIVATE
    tachyon::tachyon
    GTest::gtest_main)
tachyon_set_warnings(tachyon_tests)

# Registers each TEST() as its own ctest entry, so failures are reported per
# test and `ctest -R` can select individual cases.
gtest_discover_tests(tachyon_tests)
