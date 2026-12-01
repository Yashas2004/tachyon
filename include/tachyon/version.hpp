#pragma once

#include <string_view>

namespace tachyon {

// Library version as "major.minor.patch", taken from project(VERSION) in the
// top-level CMakeLists.txt.
//
// Placeholder API: it exists so the test and benchmark targets have a real
// symbol to link against before any order book code lands.
[[nodiscard]] std::string_view version() noexcept;

}  // namespace tachyon
