#pragma once

// Helpers shared by the pipeline's fast tests (pipeline_test.cpp) and its
// stress tests (pipeline_stress_test.cpp).

#include "tachyon/pipeline_messages.hpp"

#include <cstddef>
#include <span>

namespace tachyon::test {

// Replays a prepared list of commands. Its storage is allocated before the
// pipeline starts, so next() never allocates.
struct VectorSource {
    std::span<const Command> commands;
    std::size_t next_index = 0;

    bool next(Command& out) noexcept {
        if (next_index == commands.size()) {
            return false;
        }
        out = commands[next_index];
        ++next_index;
        return true;
    }
};

}  // namespace tachyon::test
