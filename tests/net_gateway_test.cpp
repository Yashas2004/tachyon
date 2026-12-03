// The TCP gateway on its own: the server's two-thread pipeline with the
// gateway in the I/O loop and, in place of the report publisher, a handler
// that records what comes back from the book. Checks what the gateway turns
// bytes into.

#include "tachyon/net/control.hpp"
#include "tachyon/net/gateway.hpp"
#include "tachyon/net/io_loop.hpp"
#include "tachyon/net/shared_state.hpp"
#include "tachyon/pipeline.hpp"

#include "net_shards.hpp"
#include "net_test_client.hpp"

#include <gtest/gtest.h>

#include <unistd.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <stdexcept>
#include <vector>

namespace tachyon::net::test {
namespace {

// Records messages for the test thread to inspect (a mutex is fine in a
// test). With two shards both I/O threads record into the same log, in
// the order they handle messages. It never releases slots or numbers; the
// fixture closes the fds of opened sessions after the run, standing in for
// the publisher.
struct Recording {
    std::mutex mutex;
    std::vector<Outbound> messages;

    void add(const Outbound& message) {
        const std::lock_guard<std::mutex> lock(mutex);
        messages.push_back(message);
    }
    std::vector<Outbound> snapshot() {
        const std::lock_guard<std::mutex> lock(mutex);
        return messages;
    }
    std::size_t size() {
        const std::lock_guard<std::mutex> lock(mutex);
        return messages.size();
    }
};

// Each shard's handler: forwards to the shared Recording.
struct RecordingHandler {
    Recording* recording = nullptr;
    void on_message(const Outbound& message) noexcept { recording->add(message); }
};

// Closes the fds of sessions handed to the "publisher" (after the run).
void close_opened_sessions(Recording& recording) {
    for (const Outbound& message : recording.snapshot()) {
        if (message.passthrough()) {
            const Control control = decode_control(message);
            if (control.kind == ControlKind::SessionOpen) {
                close(control.fd);
            }
        }
    }
}

class GatewayTest : public ShardedServerTest {
protected:
    GatewayTest()
        : harness_(harness_config(shards()), [this](SharedSessionState&) {
              return RecordingHandler{&handler_};
          }) {
        EXPECT_TRUE(harness_.start());
    }
    ~GatewayTest() override {
        harness_.stop();
        close_opened_sessions(handler_);
    }

    static HarnessConfig harness_config(std::size_t shards) {
        HarnessConfig c;
        c.shards = shards;
        c.max_sessions = 4;
        c.connection_numbers = 8;
        c.book = BookConfig{0, 1000, 64};
        return c;
    }

    [[nodiscard]] std::uint16_t port() const { return harness_.port(); }

    std::vector<Outbound> wait_for(std::size_t count) {
        EXPECT_TRUE(wait_until([&] { return handler_.size() >= count; }))
            << "got " << handler_.size() << " of " << count;
        return handler_.snapshot();
    }

    Recording handler_;  // before the harness: its threads record into it
    ShardedHarness<RecordingHandler, 512, 4096> harness_;
};
INSTANTIATE_TEST_SUITE_P(Shards, GatewayTest, kShardCounts, shard_count_name);

TEST_P(GatewayTest, LogonThenOrdersBecomeCommandsWithScopedIds) {
    TestClient client(port());
    ASSERT_TRUE(client.connected());
    ASSERT_TRUE(client.logon());
    NewLimit limit;
    limit.coid = 42;
    limit.price = 500;
    limit.qty = 10;
    limit.side = kSideSell;
    ASSERT_TRUE(client.send(limit));
    Cancel cancel;
    cancel.coid = 42;
    ASSERT_TRUE(client.send(cancel));

    const std::vector<Outbound> got = wait_for(3);
    ASSERT_TRUE(got[0].passthrough());
    const Control open = decode_control(got[0]);
    EXPECT_EQ(open.kind, ControlKind::SessionOpen);
    EXPECT_EQ(open.slot, 0U);
    EXPECT_GE(open.fd, 0);
    const OrderId id = internal_order_id(open.number, 42);
    EXPECT_EQ(got[1].event, Event::accepted(id, Side::Sell, 500, 10));
    EXPECT_EQ(got[2].event, Event::cancelled(id, Side::Sell, 500, 10));
}

TEST_P(GatewayTest, SessionsGetDistinctNumbersSoTheirIdsNeverCollide) {
    TestClient a(port());
    TestClient b(port());
    ASSERT_TRUE(a.logon());
    ASSERT_TRUE(wait_until([&] { return handler_.size() >= 1; }));
    ASSERT_TRUE(b.logon());
    // With two shards, b's SessionOpen and a's order may be handled by
    // different threads: wait for it so the log's order is fixed.
    ASSERT_TRUE(wait_until([&] { return handler_.size() >= 2; }));
    NewLimit limit;
    limit.coid = 1;  // the same client id in both sessions
    limit.price = 100;
    limit.qty = 5;
    ASSERT_TRUE(a.send(limit));
    ASSERT_TRUE(wait_until([&] { return handler_.size() >= 3; }));
    ASSERT_TRUE(b.send(limit));
    const std::vector<Outbound> got = wait_for(4);
    const Control open_a = decode_control(got[0]);
    const Control open_b = decode_control(got[1]);
    EXPECT_NE(open_a.number, open_b.number);
    // Slots are per gateway: two shards may both use slot 0.
    if (&harness_.shard_of_number(open_a.number) == &harness_.shard_of_number(open_b.number)) {
        EXPECT_NE(open_a.slot, open_b.slot);
    }
    EXPECT_EQ(got[2].event.type, EventType::Accepted);
    EXPECT_EQ(got[3].event.type, EventType::Accepted) << "not DuplicateOrderId";
    EXPECT_NE(got[2].event.order_id, got[3].event.order_id);
}

// One gateway handing out only [8, 10) of 16 connection numbers, as one
// shard of a sharded server does.
class RangedGatewayTest : public ::testing::Test {
protected:
    RangedGatewayTest()
        : shared_(4, 16, 8, 2),
          gateway_(GatewayConfig{}, shared_),
          io_(gateway_, handler_),
          pipeline_(config(), io_) {
        EXPECT_TRUE(pipeline_.start());
        pipeline_.go();
    }
    ~RangedGatewayTest() override {
        io_.request_stop();
        pipeline_.join();
        close_opened_sessions(recording_);
    }

    static DuplexConfig config() {
        DuplexConfig c;
        c.book = BookConfig{0, 1000, 64};
        return c;
    }
    [[nodiscard]] std::uint16_t port() const { return gateway_.port(); }

    std::vector<Outbound> wait_for(std::size_t count) {
        EXPECT_TRUE(wait_until([&] { return recording_.size() >= count; }))
            << "got " << recording_.size() << " of " << count;
        return recording_.snapshot();
    }

    Recording recording_;
    RecordingHandler handler_{&recording_};
    SharedSessionState shared_;
    TcpGateway gateway_;
    IoLoop<RecordingHandler> io_;
    DuplexPipeline<IoLoop<RecordingHandler>, 512, 4096> pipeline_;
};

TEST_F(RangedGatewayTest, HandsOutOnlyItsOwnRangeOfNumbers) {
    // Numbers 8 and 9 only: two sessions get them, and a third is refused
    // although 14 other numbers are free (they belong to other shards).
    TestClient a(port());
    ASSERT_TRUE(a.logon());
    ASSERT_TRUE(wait_until([&] { return recording_.size() >= 1; }));
    TestClient b(port());
    ASSERT_TRUE(b.logon());
    const std::vector<Outbound> got = wait_for(2);
    EXPECT_EQ(decode_control(got[0]).number, 8U);
    EXPECT_EQ(decode_control(got[1]).number, 9U);
    TestClient c(port());
    ASSERT_TRUE(c.logon());
    EXPECT_TRUE(c.wait_for_close());
    EXPECT_EQ(recording_.size(), 2U);
}

TEST(SharedSessionStateTest, RangeMustBeNonEmptyAndInsideTheNumbers) {
    EXPECT_THROW(SharedSessionState(4, 16, 8, 0), std::invalid_argument);
    EXPECT_THROW(SharedSessionState(4, 16, 16, 1), std::invalid_argument);
    EXPECT_THROW(SharedSessionState(4, 16, 8, 9), std::invalid_argument);
    SharedSessionState shared(4, 16, 8, 8);
    EXPECT_EQ(shared.first_number(), 8U);
    EXPECT_EQ(shared.numbers(), 8U);
    EXPECT_FALSE(shared.number_available(7).load());
    EXPECT_TRUE(shared.number_available(8).load());
    EXPECT_TRUE(shared.number_available(15).load());
}

TEST_P(GatewayTest, GatewayRejectsTooLargeIdsAndBadSides) {
    TestClient client(port());
    ASSERT_TRUE(client.logon());
    NewLimit too_large;
    too_large.coid = kMaxClientOrderId + 1;
    too_large.qty = 1;
    ASSERT_TRUE(client.send(too_large));
    NewMarket bad_side;
    bad_side.coid = 7;
    bad_side.qty = 1;
    bad_side.side = 2;
    ASSERT_TRUE(client.send(bad_side));
    const std::vector<Outbound> got = wait_for(3);
    const Control first = decode_control(got[1]);
    EXPECT_EQ(first.kind, ControlKind::Reject);
    EXPECT_EQ(first.coid, kMaxClientOrderId + 1);
    EXPECT_EQ(first.reason, RejectReason::ClientOrderIdTooLarge);
    EXPECT_EQ(first.rejected_type, MsgType::NewLimit);
    const Control second = decode_control(got[2]);
    EXPECT_EQ(second.reason, RejectReason::BadSide);
    EXPECT_EQ(second.rejected_type, MsgType::NewMarket);
}

TEST_P(GatewayTest, GarbageBeforeLogonClosesQuietlyAndTheServerCarriesOn) {
    TestClient bad(port());
    const std::array<std::byte, 16> garbage = {std::byte{0xFF}, std::byte{0xFF}};
    ASSERT_TRUE(bad.send_bytes(garbage));
    EXPECT_TRUE(bad.wait_for_close());
    // Never logged on, so the publisher never hears of it.
    TestClient good(port());
    ASSERT_TRUE(good.logon());
    const std::vector<Outbound> got = wait_for(1);
    EXPECT_EQ(decode_control(got[0]).kind, ControlKind::SessionOpen);
    EXPECT_EQ(handler_.size(), 1U);
}

TEST_P(GatewayTest, MalformedFrameAfterLogonClosesInBand) {
    TestClient client(port());
    ASSERT_TRUE(client.logon());
    ASSERT_TRUE(wait_until([&] { return handler_.size() >= 1; }));
    Cancel cancel;
    cancel.coid = 1;
    stamp_header(cancel, 2);
    std::array<std::byte, sizeof(Cancel)> bytes{};
    (void)write_message(cancel, bytes);
    bytes[0] = std::byte{17};  // wrong length
    ASSERT_TRUE(client.send_bytes(bytes));
    const std::vector<Outbound> got = wait_for(2);
    const Control close = decode_control(got[1]);
    EXPECT_EQ(close.kind, ControlKind::SessionClose);
    EXPECT_EQ(close.slot, decode_control(got[0]).slot);
}

TEST_P(GatewayTest, SequenceGapClosesTheSession) {
    TestClient client(port());
    ASSERT_TRUE(client.logon());
    Cancel cancel;
    stamp_header(cancel, 3);  // expected 2
    std::array<std::byte, sizeof(Cancel)> bytes{};
    (void)write_message(cancel, bytes);
    ASSERT_TRUE(client.send_bytes(bytes));
    const std::vector<Outbound> got = wait_for(2);
    EXPECT_EQ(decode_control(got[1]).kind, ControlKind::SessionClose);
}

TEST_P(GatewayTest, PartialFramesAcrossWritesAreReassembled) {
    TestClient client(port());
    ASSERT_TRUE(client.logon());
    ASSERT_TRUE(wait_until([&] { return handler_.size() >= 1; }));
    // Three orders sent one byte at a time.
    std::array<std::byte, 3 * sizeof(NewLimit)> stream{};
    for (std::uint32_t i = 0; i < 3; ++i) {
        NewLimit limit;
        limit.coid = 10 + i;
        limit.price = 100;
        limit.qty = 1;
        stamp_header(limit, 2 + i);
        (void)write_message(limit, std::span(stream).subspan(i * sizeof(NewLimit)));
    }
    for (const std::byte b : stream) {
        ASSERT_TRUE(client.send_bytes(std::span(&b, 1)));
    }
    const std::vector<Outbound> got = wait_for(4);
    for (std::size_t i = 1; i <= 3; ++i) {
        EXPECT_EQ(got[i].event.type, EventType::Accepted);
        EXPECT_EQ(coid_of(got[i].event.order_id), 10 + (i - 1));
    }
}

}  // namespace
}  // namespace tachyon::net::test
