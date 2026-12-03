// The whole server over loopback TCP, with flowgen order flow:
//
//   - one session: the report stream is byte for byte what translating a
//     single-threaded book's events into the protocol gives;
//   - many sessions at once: no exact expectation exists (the interleaving
//     of sessions at the book is up to the scheduler), so check invariants
//     instead: every accepted order reaches exactly one terminal state,
//     fill quantities balance between takers and makers, sequence numbers
//     are gap-free, and no order is left resting after a final cancel pass.

#include "flowgen/flowgen.hpp"
#include "tachyon/net/control.hpp"
#include "tachyon/net/server.hpp"

#include "net_shards.hpp"
#include "net_test_client.hpp"
#include "test_support.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <map>
#include <memory>
#include <span>
#include <thread>
#include <unordered_map>
#include <vector>

// Commands per case. Sanitizers slow every syscall and handoff, so CMake
// sets fewer for them; TACHYON_NET_COMMANDS overrides at run time.
#ifndef TACHYON_NET_TEST_COMMANDS
#define TACHYON_NET_TEST_COMMANDS 200'000
#endif

namespace tachyon::net::test {
namespace {

std::size_t command_count() {
    if (const char* text = std::getenv("TACHYON_NET_COMMANDS")) {
        return static_cast<std::size_t>(std::strtoull(text, nullptr, 0));
    }
    return TACHYON_NET_TEST_COMMANDS;
}

ServerConfig server_config(std::size_t shards) {
    ServerConfig config;
    config.shards = shards;
    config.max_sessions = 16;
    // Readers under the sanitizers can fall well behind; a slow-consumer
    // drop is not what these tests are about.
    config.publisher.send_buffer_bytes = std::size_t{2} << 20;
    return config;
}

std::vector<Command> flow(std::size_t count, std::uint64_t seed) {
    flowgen::FlowConfig config;
    config.seed = seed;
    flowgen::FlowGenerator generator(config);
    std::vector<Command> commands;
    commands.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        commands.push_back(generator.next());
    }
    return commands;
}

std::uint8_t wire_side(Side side) {
    return side == Side::Buy ? kSideBuy : kSideSell;
}
std::uint8_t wire_type(OrderType type) {
    return type == OrderType::Limit ? kOrderTypeLimit : kOrderTypeMarket;
}

// The expected report stream of a single session, built from the protocol
// spec (docs/protocol.md) rather than from the publisher's code.
class ExpectedStream {
public:
    template <typename M>
    void add(M message) {
        stamp_header(message, seq_++);
        std::array<std::byte, sizeof(M)> bytes{};
        (void)write_message(message, bytes);
        bytes_.insert(bytes_.end(), bytes.begin(), bytes.end());
    }

    void add_event(const Event& e, CommandType command) {
        switch (e.type) {
            case EventType::Accepted: {
                Accepted m;
                m.coid = coid_of(e.order_id);
                m.price = e.price;
                m.qty = e.qty;
                m.side = wire_side(e.side);
                m.order_type = wire_type(e.order_type);
                add(m);
                break;
            }
            case EventType::Fill: {
                Fill taker;
                taker.coid = coid_of(e.order_id);
                taker.price = e.price;
                taker.qty = e.qty;
                taker.side = wire_side(e.side);
                taker.liquidity = kLiquidityTaker;
                taker.order_type = wire_type(e.order_type);
                add(taker);
                Fill maker;
                maker.coid = coid_of(e.maker_id);
                maker.price = e.price;
                maker.qty = e.qty;
                maker.side = wire_side(opposite(e.side));
                maker.liquidity = kLiquidityMaker;
                maker.order_type = kOrderTypeLimit;
                add(maker);
                break;
            }
            case EventType::Cancelled: {
                Cancelled m;
                m.coid = coid_of(e.order_id);
                m.price = e.price;
                m.qty = e.qty;
                m.order_type = wire_type(e.order_type);
                add(m);
                break;
            }
            case EventType::Reduced: {
                Reduced m;
                m.coid = coid_of(e.order_id);
                m.qty = e.qty;
                add(m);
                break;
            }
            case EventType::Rejected: {
                static constexpr MsgType kRequest[] = {MsgType::NewLimit, MsgType::NewMarket,
                                                       MsgType::Cancel, MsgType::Reduce};
                Rejected m;
                m.coid = coid_of(e.order_id);
                m.reason = static_cast<RejectReason>(e.status);
                m.rejected_type = kRequest[static_cast<std::size_t>(command)];
                add(m);
                break;
            }
        }
    }

    [[nodiscard]] std::span<const std::byte> bytes() const { return bytes_; }

private:
    std::vector<std::byte> bytes_;
    std::uint32_t seq_ = 1;
};

class NetLoopbackStress : public ShardedServerTest {};
INSTANTIATE_TEST_SUITE_P(Shards, NetLoopbackStress, kShardCounts, shard_count_name);

TEST_P(NetLoopbackStress, SingleSessionReportsMatchASingleThreadedBook) {
    const std::vector<Command> commands = flow(command_count(), 11);
    Server server(server_config(shards()));
    server.start();
    server.go();

    TestClient client(server.port());
    const std::optional<std::uint16_t> number = try_logon(client);
    ASSERT_TRUE(number.has_value());

    // The reference: the same stream through a single-threaded book, with
    // the ids the gateway gives this session's orders.
    ExpectedStream expected;
    LogonAck ack;
    ack.session_id = *number;
    expected.add(ack);
    {
        tachyon::test::RecordingSink sink;
        OrderBook<tachyon::test::RecordingSink> book(server_config(shards()).book, sink);
        for (Command command : commands) {
            command.id = internal_order_id(*number, command.id);
            (void)apply(book, command);
            for (const Event& event : sink.take()) {
                expected.add_event(event, command.type);
            }
        }
    }

    std::atomic<bool> send_failed{false};
    std::thread sender([&] {
        for (const Command& command : commands) {
            if (!send_command(client, command)) {
                send_failed.store(true);
                return;
            }
        }
    });

    // The LogonAck was already read; compare everything after it.
    const std::span<const std::byte> want = expected.bytes();
    std::size_t offset = sizeof(LogonAck);
    std::size_t reports = 1;
    while (offset < want.size()) {
        const std::vector<Report> got = client.read(1);
        if (got.empty()) {
            ADD_FAILURE() << "stream ended after " << reports << " reports";
            break;
        }
        const std::vector<std::byte>& bytes = got[0].bytes;
        if (offset + bytes.size() > want.size() ||
            !std::equal(bytes.begin(), bytes.end(), want.begin() + static_cast<long>(offset))) {
            ADD_FAILURE() << "report " << reports << " differs (type "
                          << static_cast<int>(got[0].type) << ")";
            break;
        }
        offset += bytes.size();
        ++reports;
    }
    sender.join();
    EXPECT_FALSE(send_failed.load());
    server.request_stop();
    server.join();
    EXPECT_EQ(server.gateway_stats().commands, commands.size());
    EXPECT_EQ(server.publisher_stats().slow_consumer_drops, 0U);
}

// ---- Many sessions ----

constexpr std::size_t kSessions = 8;
// A Cancel of this coid is a barrier: the session's Rejected for it comes
// after the reports of everything the session sent before it.
constexpr std::uint64_t kBarrier = kMaxClientOrderId;

// What one session's reader saw, checked after the run.
struct SessionView {
    struct OrderState {
        bool market = false;
        bool terminal = false;
        Qty remaining = 0;
    };

    std::unordered_map<std::uint64_t, OrderState> orders;
    std::vector<std::uint64_t> to_cancel;  // filled at barrier 2
    std::uint64_t violations = 0;
    std::uint64_t unexpected_rejects = 0;
    std::uint64_t seq_gaps = 0;
    std::uint64_t accepted = 0;
    std::uint64_t terminal = 0;
    std::map<Price, std::uint64_t> taker_qty;  // by price
    std::map<Price, std::uint64_t> maker_qty;
    std::uint64_t taker_fills = 0;
    std::uint64_t maker_fills = 0;
    bool failed = false;
    std::atomic<int> barriers{0};

    void end(OrderState& order) {
        order.terminal = true;
        order.remaining = 0;
        ++terminal;
    }

    void fill(std::uint64_t coid, Qty qty) {
        auto it = orders.find(coid);
        if (it == orders.end() || it->second.terminal || qty > it->second.remaining) {
            ++violations;
            return;
        }
        it->second.remaining -= qty;
        if (it->second.remaining == 0) {
            end(it->second);
        }
    }

    // Applies one report to this session's view.
    void apply(const Report& report) {
        switch (report.type) {
            case MsgType::Accepted: {
                const auto m = report.as<Accepted>();
                auto [it, inserted] = orders.try_emplace(m.coid);
                if (!inserted) {
                    ++violations;  // accepted twice
                }
                it->second.market = m.order_type == kOrderTypeMarket;
                it->second.remaining = m.qty;
                ++accepted;
                break;
            }
            case MsgType::Fill: {
                const auto m = report.as<Fill>();
                if (m.liquidity == kLiquidityTaker) {
                    taker_qty[m.price] += m.qty;
                    ++taker_fills;
                } else {
                    maker_qty[m.price] += m.qty;
                    ++maker_fills;
                }
                fill(m.coid, m.qty);
                break;
            }
            case MsgType::Cancelled: {
                const auto m = report.as<Cancelled>();
                auto it = orders.find(m.coid);
                if (it == orders.end() || it->second.terminal ||
                    m.qty != it->second.remaining) {
                    ++violations;
                    break;
                }
                end(it->second);
                break;
            }
            case MsgType::Reduced: {
                const auto m = report.as<Reduced>();
                auto it = orders.find(m.coid);
                if (it == orders.end() || it->second.terminal ||
                    m.qty >= it->second.remaining) {
                    ++violations;
                    break;
                }
                it->second.remaining = m.qty;
                break;
            }
            case MsgType::Rejected: {
                const auto m = report.as<Rejected>();
                if (m.coid == kBarrier) {
                    on_barrier();
                    break;
                }
                // Cancels and reduces are generated against flowgen's own
                // single-stream view; with sessions interleaved, the order
                // may already have traded away. Nothing else may fail.
                const bool late = m.reason == RejectReason::UnknownOrderId &&
                                  (m.rejected_type == MsgType::Cancel ||
                                   m.rejected_type == MsgType::Reduce);
                if (!late) {
                    ++unexpected_rejects;
                }
                break;
            }
            default:
                ++violations;
                break;
        }
    }

    void on_barrier() {
        if (barriers.load(std::memory_order_relaxed) == 1) {
            // Every report caused by phase 1 is now in (see the test), so
            // this view is exact: these are the orders still resting.
            for (const auto& [coid, order] : orders) {
                if (!order.terminal && !order.market) {
                    to_cancel.push_back(coid);
                }
            }
        }
        // release: the view above is complete before the sender reads it.
        barriers.fetch_add(1, std::memory_order_release);
    }

    void read_all(TestClient& client) {
        std::uint32_t expected_seq = 2;  // after the LogonAck
        while (barriers.load(std::memory_order_relaxed) < 3) {
            const std::vector<Report> got = client.read(1, std::chrono::milliseconds(20000));
            if (got.empty()) {
                failed = true;
                barriers.store(3, std::memory_order_release);  // unblock the sender
                return;
            }
            if (read_message<Header>(got[0].bytes).session_seq != expected_seq) {
                ++seq_gaps;
            }
            ++expected_seq;
            apply(got[0]);
        }
    }
};

TEST_P(NetLoopbackStress, ManySessionsKeepEveryInvariant) {
    // One flowgen stream, sharded by client order id: a cancel or reduce
    // always goes to the session that placed the order.
    const std::vector<Command> commands = flow(command_count(), 23);
    Server server(server_config(shards()));
    server.start();
    server.go();

    std::vector<std::unique_ptr<TestClient>> clients;
    std::vector<std::unique_ptr<SessionView>> views;
    std::vector<std::uint16_t> numbers;
    for (std::size_t s = 0; s < kSessions; ++s) {
        clients.push_back(std::make_unique<TestClient>(server.port()));
        views.push_back(std::make_unique<SessionView>());
        const std::optional<std::uint16_t> number = try_logon(*clients.back());
        ASSERT_TRUE(number.has_value());
        numbers.push_back(*number);
    }

    std::vector<std::thread> readers;
    for (std::size_t s = 0; s < kSessions; ++s) {
        readers.emplace_back([&, s] { views[s]->read_all(*clients[s]); });
    }

    const auto barrier = [&](int round) {
        Cancel cancel;
        cancel.coid = kBarrier;
        for (std::size_t s = 0; s < kSessions; ++s) {
            EXPECT_TRUE(clients[s]->send(cancel));
        }
        for (std::size_t s = 0; s < kSessions; ++s) {
            // acquire: pairs with the reader's release in on_barrier().
            EXPECT_TRUE(wait_until(
                [&] { return views[s]->barriers.load(std::memory_order_acquire) >= round; },
                std::chrono::milliseconds(60000)));
        }
    };

    // Phase 1: the flow.
    for (const Command& command : commands) {
        ASSERT_TRUE(send_command(*clients[command.id % kSessions], command));
    }
    // Barrier 1 is behind every phase-1 command of its own session, but a
    // maker fill caused by another session's command can still be in
    // flight to it. Barrier 2 is sent after every barrier 1 was seen, so
    // after every phase-1 command was matched: once it is back, each
    // session has seen every phase-1 report addressed to it. (With two
    // shards too: a maker fill from the other shard was pushed to this
    // session's event ring when it was matched, before barrier 2, and
    // each ring is delivered in order.)
    barrier(1);
    barrier(2);
    // Phase 2: cancel everything each session believes still rests. No
    // order can trade now, so these all succeed.
    for (std::size_t s = 0; s < kSessions; ++s) {
        for (const std::uint64_t coid : views[s]->to_cancel) {
            Cancel cancel;
            cancel.coid = coid;
            ASSERT_TRUE(clients[s]->send(cancel));
        }
    }
    barrier(3);
    for (std::thread& reader : readers) {
        reader.join();
    }
    server.request_stop();
    server.join();

    std::uint64_t accepted = 0;
    std::uint64_t terminal = 0;
    std::uint64_t not_terminal = 0;
    std::map<Price, std::uint64_t> taker_qty;
    std::map<Price, std::uint64_t> maker_qty;
    std::uint64_t taker_fills = 0;
    std::uint64_t maker_fills = 0;
    for (std::size_t s = 0; s < kSessions; ++s) {
        SCOPED_TRACE(s);
        const SessionView& view = *views[s];
        EXPECT_FALSE(view.failed);
        EXPECT_EQ(view.violations, 0U);
        EXPECT_EQ(view.unexpected_rejects, 0U);
        EXPECT_EQ(view.seq_gaps, 0U);
        for (const auto& [coid, order] : view.orders) {
            if (!order.terminal) {
                ++not_terminal;
            }
        }
        accepted += view.accepted;
        terminal += view.terminal;
        for (const auto& [price, qty] : view.taker_qty) {
            taker_qty[price] += qty;
        }
        for (const auto& [price, qty] : view.maker_qty) {
            maker_qty[price] += qty;
        }
        taker_fills += view.taker_fills;
        maker_fills += view.maker_fills;
        EXPECT_EQ(server.publisher(server.shard_of_number(numbers[s])).resting_orders(numbers[s]),
                  0U);
    }
    // Exactly one terminal state per accepted order.
    EXPECT_GT(accepted, commands.size() / 2);
    EXPECT_EQ(terminal, accepted);
    EXPECT_EQ(not_terminal, 0U);
    // Every fill was reported once to its taker and once to its maker.
    EXPECT_GT(taker_fills, 0U);
    EXPECT_EQ(taker_fills, maker_fills);
    EXPECT_EQ(taker_qty, maker_qty);
    EXPECT_EQ(server.publisher_stats().slow_consumer_drops, 0U);
    EXPECT_EQ(server.publisher_stats().dropped, 0U);
}

}  // namespace
}  // namespace tachyon::net::test
