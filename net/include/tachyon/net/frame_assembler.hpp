#pragma once

// Reassembles protocol frames from a TCP byte stream, in a fixed buffer
// supplied by the owner (the gateway gives each session slot one,
// allocated at startup).
//
// TCP delivers bytes, not messages: one read can end mid-frame or hold many
// frames. The assembler keeps what has arrived, hands out complete frames
// in order, and leaves a trailing partial frame for the next read. It knows
// nothing about sockets, so it is tested directly with arbitrary splits of
// a byte stream (tests/net_framing_fuzz_test.cpp).
//
// Use:
//   read(fd, assembler.writable())  ->  assembler.commit(n)
//   while ((frame = assembler.next()).status == Complete) { handle frame }
//   assembler.compact()             // before the next read
//
// A caller may stop taking frames early (backpressure); the rest stay
// buffered and come out of the next next() calls. Malformed is final: the
// stream cannot be resynchronised after a bad header, so the caller closes
// the connection.
//
// Cost: a frame is handed out as a view into the buffer, so there is no
// copy until the caller's read_message(). compact() moves at most one
// partial frame (under kMaxMessageSize bytes) to the front.

#include "tachyon/net/codec.hpp"

#include <cassert>
#include <cstddef>
#include <cstring>
#include <span>

namespace tachyon::net {

class FrameAssembler {
public:
    struct Next {
        FrameStatus status = FrameStatus::NeedMore;
        MsgType type = MsgType::Logon;
        std::uint32_t session_seq = 0;
        std::span<const std::byte> frame;  // valid until compact() or commit()
    };

    // `storage` must outlive the assembler and hold at least one message.
    FrameAssembler(std::span<std::byte> storage, Direction direction) noexcept
        : storage_(storage), direction_(direction) {
        assert(storage.size() >= kMaxMessageSize);
    }

    // Free space after the buffered bytes, to read into. Empty when the
    // buffer is full of frames not yet taken.
    [[nodiscard]] std::span<std::byte> writable() noexcept { return storage_.subspan(end_); }

    // Records that `n` bytes were written into writable().
    void commit(std::size_t n) noexcept {
        assert(n <= storage_.size() - end_);
        end_ += n;
    }

    // The next complete frame, NeedMore if only part of one is buffered, or
    // Malformed (final).
    [[nodiscard]] Next next() noexcept {
        Next result;
        if (malformed_) {
            result.status = FrameStatus::Malformed;
            return result;
        }
        const std::span<const std::byte> pending(storage_.data() + begin_, end_ - begin_);
        const FrameInfo info = decode_frame(pending, direction_);
        result.status = info.status;
        if (info.status == FrameStatus::Malformed) {
            malformed_ = true;
        } else if (info.status == FrameStatus::Complete) {
            result.type = info.type;
            result.session_seq = info.session_seq;
            result.frame = pending.first(info.size);
            begin_ += info.size;
        }
        return result;
    }

    // Moves the unconsumed bytes to the front of the buffer, making room
    // for the next read.
    void compact() noexcept {
        if (begin_ == 0) {
            return;
        }
        const std::size_t left = end_ - begin_;
        if (left > 0) {
            std::memmove(storage_.data(), storage_.data() + begin_, left);
        }
        begin_ = 0;
        end_ = left;
    }

    [[nodiscard]] std::size_t buffered() const noexcept { return end_ - begin_; }
    [[nodiscard]] bool malformed() const noexcept { return malformed_; }

    // Forgets everything, for reuse by a new connection.
    void reset() noexcept {
        begin_ = 0;
        end_ = 0;
        malformed_ = false;
    }

private:
    std::span<std::byte> storage_;
    Direction direction_;
    std::size_t begin_ = 0;  // first unconsumed byte
    std::size_t end_ = 0;    // one past the last buffered byte
    bool malformed_ = false;
};

}  // namespace tachyon::net
