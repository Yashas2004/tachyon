// Framing fuzz test: FrameAssembler must turn any split of a valid byte
// stream into exactly the original frames, and turn garbage, truncation
// and corrupt headers into NeedMore or Malformed without ever reading out
// of bounds (run under ASan/UBSan in the debug preset).

#include "tachyon/net/codec.hpp"
#include "tachyon/net/frame_assembler.hpp"
#include "tachyon/net/protocol.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <random>
#include <span>
#include <string>
#include <vector>

namespace tachyon::net {
namespace {

constexpr auto kIn = Direction::ClientToServer;

template <typename M>
void append(std::vector<std::byte>& stream, M message, std::uint32_t seq) {
    stamp_header(message, seq);
    const std::size_t at = stream.size();
    stream.resize(at + sizeof(M));
    (void)write_message(message, std::span(stream).subspan(at));
}

// A valid client stream of `count` random messages, and the frame sizes in
// order.
std::vector<std::byte> valid_stream(std::mt19937_64& rng, std::size_t count,
                                    std::vector<std::size_t>& sizes) {
    std::vector<std::byte> stream;
    std::uniform_int_distribution<int> kind(0, 5);
    for (std::uint32_t seq = 1; seq <= count; ++seq) {
        const std::size_t before = stream.size();
        switch (kind(rng)) {
            case 0: append(stream, Logon{}, seq); break;
            case 1: {
                NewLimit m;
                m.coid = rng();
                m.price = static_cast<std::int64_t>(rng());
                m.qty = static_cast<std::uint32_t>(rng());
                m.side = static_cast<std::uint8_t>(rng() & 1);
                append(stream, m, seq);
                break;
            }
            case 2: {
                NewMarket m;
                m.coid = rng();
                m.qty = static_cast<std::uint32_t>(rng());
                append(stream, m, seq);
                break;
            }
            case 3: {
                Cancel m;
                m.coid = rng();
                append(stream, m, seq);
                break;
            }
            case 4: {
                Reduce m;
                m.coid = rng();
                m.reduce_by = static_cast<std::uint32_t>(rng());
                append(stream, m, seq);
                break;
            }
            default: append(stream, Logout{}, seq); break;
        }
        sizes.push_back(stream.size() - before);
    }
    return stream;
}

struct Outcome {
    std::vector<std::vector<std::byte>> frames;
    bool malformed = false;
};

// Feeds `stream` through an assembler with a `capacity`-byte buffer, in
// chunks of random size up to `max_chunk`, sometimes taking only a few
// frames per pass (as the gateway does under backpressure).
Outcome feed(std::span<const std::byte> stream, std::size_t capacity, std::size_t max_chunk,
             std::mt19937_64& rng) {
    std::vector<std::byte> storage(capacity);
    FrameAssembler assembler(storage, kIn);
    Outcome out;
    std::size_t sent = 0;
    std::uniform_int_distribution<std::size_t> chunk(1, max_chunk);
    std::uniform_int_distribution<int> take(0, 3);
    while (true) {
        const std::span<std::byte> room = assembler.writable();
        const std::size_t n = std::min({chunk(rng), room.size(), stream.size() - sent});
        std::copy_n(stream.begin() + static_cast<std::ptrdiff_t>(sent), n, room.begin());
        assembler.commit(n);
        sent += n;
        bool progress = n > 0;
        // Take all frames, or stop after a few (the rest must survive).
        const int limit = take(rng) == 0 ? 2 : 1'000'000;
        for (int taken = 0; taken < limit; ++taken) {
            const FrameAssembler::Next next = assembler.next();
            if (next.status == FrameStatus::Malformed) {
                out.malformed = true;
                return out;
            }
            if (next.status == FrameStatus::NeedMore) {
                break;
            }
            out.frames.emplace_back(next.frame.begin(), next.frame.end());
            progress = true;
        }
        assembler.compact();
        // Done once the whole stream is in and a pass yields nothing more.
        if (sent == stream.size() && !progress) {
            return out;
        }
    }
}

std::vector<std::vector<std::byte>> split(std::span<const std::byte> stream,
                                          const std::vector<std::size_t>& sizes) {
    std::vector<std::vector<std::byte>> frames;
    std::size_t at = 0;
    for (const std::size_t size : sizes) {
        frames.emplace_back(stream.begin() + static_cast<std::ptrdiff_t>(at),
                            stream.begin() + static_cast<std::ptrdiff_t>(at + size));
        at += size;
    }
    return frames;
}

TEST(NetFramingFuzz, AnySplitDecodesToTheSameFrames) {
    for (std::uint64_t seed = 1; seed <= 200; ++seed) {
        std::mt19937_64 rng(seed);
        std::vector<std::size_t> sizes;
        const std::vector<std::byte> stream = valid_stream(rng, 300, sizes);
        const auto want = split(stream, sizes);
        // Buffers from exactly one max message (worst case: every frame
        // straddles a read) up to roomy; chunks from 1 byte up.
        for (const std::size_t capacity : {kMaxMessageSize, std::size_t{33}, std::size_t{100},
                                           std::size_t{4096}}) {
            for (const std::size_t max_chunk : {std::size_t{1}, std::size_t{7}, std::size_t{64},
                                                std::size_t{5000}}) {
                const Outcome got = feed(stream, capacity, max_chunk, rng);
                ASSERT_FALSE(got.malformed) << "seed " << seed;
                ASSERT_EQ(got.frames, want)
                    << "seed " << seed << " capacity " << capacity << " chunk " << max_chunk;
            }
        }
    }
}

TEST(NetFramingFuzz, TruncatedStreamStopsCleanlyAtTheCut) {
    for (std::uint64_t seed = 1; seed <= 200; ++seed) {
        std::mt19937_64 rng(seed);
        std::vector<std::size_t> sizes;
        const std::vector<std::byte> stream = valid_stream(rng, 50, sizes);
        const std::size_t cut = std::uniform_int_distribution<std::size_t>(0, stream.size())(rng);
        // Frames wholly before the cut come out; the partial one waits.
        std::size_t whole = 0;
        std::size_t at = 0;
        while (whole < sizes.size() && at + sizes[whole] <= cut) {
            at += sizes[whole];
            ++whole;
        }
        const Outcome got = feed(std::span(stream).first(cut), 4096, 64, rng);
        EXPECT_FALSE(got.malformed) << "seed " << seed;
        EXPECT_EQ(got.frames.size(), whole) << "seed " << seed << " cut " << cut;
    }
}

TEST(NetFramingFuzz, CorruptLengthOrVersionIsMalformedAtThatFrame) {
    for (std::uint64_t seed = 1; seed <= 200; ++seed) {
        std::mt19937_64 rng(seed);
        std::vector<std::size_t> sizes;
        std::vector<std::byte> stream = valid_stream(rng, 50, sizes);
        const std::size_t victim = std::uniform_int_distribution<std::size_t>(0, 49)(rng);
        std::size_t offset = 0;
        for (std::size_t i = 0; i < victim; ++i) {
            offset += sizes[i];
        }
        // Byte 0 or 1 (length) or 3 (version): any change makes the header
        // invalid. (Type is not tested here: two types share some sizes, so
        // a changed type can still be a valid frame of another type, which
        // TCP's own checksum, not this protocol, is meant to prevent.)
        const std::size_t field = std::array<std::size_t, 3>{0, 1, 3}[rng() % 3];
        const auto flip = static_cast<std::byte>(1 + rng() % 255);
        stream[offset + field] ^= flip;
        const Outcome got = feed(stream, 256, 40, rng);
        EXPECT_TRUE(got.malformed) << "seed " << seed;
        EXPECT_EQ(got.frames.size(), victim) << "seed " << seed;
    }
}

TEST(NetFramingFuzz, RandomGarbageNeverCrashes) {
    std::size_t malformed = 0;
    for (std::uint64_t seed = 1; seed <= 2000; ++seed) {
        std::mt19937_64 rng(seed);
        std::vector<std::byte> garbage(1 + rng() % 512);
        for (std::byte& b : garbage) {
            b = static_cast<std::byte>(rng());
        }
        const Outcome got = feed(garbage, 64, 1 + rng() % 100, rng);
        // Whatever was accepted really is a valid frame.
        for (const auto& frame : got.frames) {
            EXPECT_EQ(decode_frame(frame, kIn).status, FrameStatus::Complete);
        }
        malformed += got.malformed ? 1 : 0;
    }
    EXPECT_GT(malformed, 1900U) << "random bytes are almost never a valid header";
}

TEST(NetFramingFuzz, MalformedIsFinalAndResetRecovers) {
    std::array<std::byte, 64> storage{};
    FrameAssembler assembler(storage, kIn);
    const std::span<std::byte> room = assembler.writable();
    std::fill_n(room.begin(), 16, std::byte{0xFF});
    assembler.commit(16);
    EXPECT_EQ(assembler.next().status, FrameStatus::Malformed);
    EXPECT_EQ(assembler.next().status, FrameStatus::Malformed);
    EXPECT_TRUE(assembler.malformed());
    assembler.reset();
    EXPECT_FALSE(assembler.malformed());
    EXPECT_EQ(assembler.buffered(), 0U);
    EXPECT_EQ(assembler.next().status, FrameStatus::NeedMore);
}

}  // namespace
}  // namespace tachyon::net
