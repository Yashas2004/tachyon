#include "tachyon/version.hpp"

#include <gtest/gtest.h>

// Placeholder test: proves GoogleTest is wired up and that the test binary
// links against the tachyon library. Remove once real tests exist.
TEST(Version, MatchesProjectVersion) {
    EXPECT_EQ(tachyon::version(), "0.1.0");
}
