#include <chrono>
#include <cstdint>
#include <memory>
#include <set>
#include <thread>

#include <gtest/gtest.h>

#include "axon/storage/dataset.hpp"
#include "axon/transfer/session.hpp"

namespace {

using namespace std::chrono_literals;
using axon::Session;
using axon::SessionTable;
using axon::Topic;

const auto topic = std::make_shared<const Topic>(
    Topic{.name = "t", .dir = "/nowhere", .files = {{"a", 100, 0}, {"b", 50, 0}}});

TEST(Session, CountsBytesSentAgain) {
    Session s{1, topic};
    s.record_sent(0, 0, 40);   // first 40 bytes
    s.record_sent(0, 40, 30);  // next 30: nothing repeated
    EXPECT_EQ(s.stats().redundant, 0u);
    s.record_sent(0, 50, 50);  // resumed at 50 after a cut: 50..70 again
    EXPECT_EQ(s.stats().payload, 120u);
    EXPECT_EQ(s.stats().redundant, 20u);
    s.record_sent(0, 0, 10);  // entirely old
    EXPECT_EQ(s.stats().redundant, 30u);
    s.record_sent(1, 0, 50);  // another file is counted separately
    EXPECT_EQ(s.stats().redundant, 30u);
    EXPECT_EQ(s.stats().payload, 180u);
}

TEST(Session, CountsBytesSentAgainInAnyOrder) {
    Session s{1, topic};
    s.record_sent(0, 60, 20);  // 60..80, as when another connection has a later chunk
    s.record_sent(0, 0, 20);   // 0..20
    s.record_sent(0, 30, 10);  // 30..40
    EXPECT_EQ(s.stats().redundant, 0u);
    EXPECT_EQ(s.bytes_left(), 100u);
    s.record_sent(0, 10, 60);  // 10..70: 10..20, 30..40 and 60..70 again
    EXPECT_EQ(s.stats().redundant, 30u);
    EXPECT_EQ(s.bytes_left(), 70u);
    s.record_sent(0, 80, 20);  // touches 0..80
    EXPECT_EQ(s.stats().redundant, 30u);
    s.record_sent(1, 20, 10);
    s.record_sent(1, 0, 50);  // 20..30 again, although file 0 was sent past this offset too
    EXPECT_EQ(s.stats().redundant, 40u);
    EXPECT_EQ(s.bytes_left(), 0u);
    s.record_sent(0, 0, 100);
    EXPECT_EQ(s.stats().redundant, 140u);
}

TEST(Session, ForgetsRangesRatherThanGrowWithoutLimit) {
    Session s{1, std::make_shared<const Topic>(Topic{.name = "t", .dir = "/nowhere", .files = {{"a", 10'000, 0}}})};
    for (std::uint64_t i = 0; i < 5000; ++i) {
        s.record_sent(0, 2 * i, 1);  // every other byte: nothing merges
    }
    s.record_sent(0, 0, 1);
    EXPECT_EQ(s.stats().redundant, 0u) << "byte 0 was forgotten";
    s.record_sent(0, 9998, 1);
    EXPECT_EQ(s.stats().redundant, 1u) << "recent ranges are still known";
    s.record_sent(0, 0, 10'000);
    EXPECT_EQ(s.bytes_left(), 0u) << "must not wrap around";
}

TEST(Session, CountsConnections) {
    Session s{1, topic};
    s.connected();
    s.connected();
    EXPECT_EQ(s.stats().connections, 2u);
}

TEST(Session, OwnsItsTopicUntilTheSessionEnds) {
    auto snapshot = std::make_shared<const Topic>(*topic);
    const std::weak_ptr<const Topic> weak = snapshot;
    {
        const Session session{1, snapshot};
        snapshot.reset();
        ASSERT_FALSE(weak.expired());
        EXPECT_EQ(session.topic().name, "t");
    }
    EXPECT_TRUE(weak.expired());
}

TEST(SessionTable, IdsAreRandomNonZeroAndUnique) {
    SessionTable table{10min, 1000};
    std::set<std::uint64_t> ids;
    for (int i = 0; i < 200; ++i) {
        const auto s = table.create(topic);
        EXPECT_NE(s->id(), 0u);
        ids.insert(s->id());
    }
    EXPECT_EQ(ids.size(), 200u);
    EXPECT_EQ(table.size(), 200u);
}

TEST(SessionTable, FindAndFinish) {
    SessionTable table{10min, 1000};
    const auto id = table.create(topic)->id();
    ASSERT_NE(table.find(id), nullptr);
    EXPECT_EQ(&table.find(id)->topic(), topic.get());
    EXPECT_EQ(table.find(id + 1), nullptr);
    table.finish(id);
    EXPECT_EQ(table.find(id), nullptr);
}

TEST(SessionTable, IdleSessionExpires) {
    SessionTable table{50ms, 1000};
    const auto id = table.create(topic)->id();  // nobody keeps a reference
    std::this_thread::sleep_for(120ms);
    EXPECT_EQ(table.find(id), nullptr);
    EXPECT_EQ(table.size(), 0u);
}

TEST(SessionTable, SessionInUseDoesNotExpire) {
    SessionTable table{50ms, 1000};
    const std::shared_ptr<Session> held = table.create(topic);  // a connection is using it
    std::this_thread::sleep_for(120ms);
    EXPECT_EQ(table.find(held->id()), held);
}

TEST(SessionTable, FullTableForgetsTheSessionUnusedForLongest) {
    SessionTable table{10min, 3};
    const std::shared_ptr<Session> held = table.create(topic);  // oldest, but in use
    const auto a = table.create(topic)->id();
    const auto b = table.create(topic)->id();
    table.find(a)->record_sent(0, 0, 1);  // now `b` is the one unused for longest
    const auto c = table.create(topic)->id();
    EXPECT_EQ(table.size(), 3u);
    EXPECT_EQ(table.find(b), nullptr);
    EXPECT_NE(table.find(a), nullptr);
    EXPECT_NE(table.find(c), nullptr);
    EXPECT_EQ(table.find(held->id()), held);
}

TEST(SessionTable, ActivityKeepsASessionAlive) {
    SessionTable table{150ms, 1000};
    const auto id = table.create(topic)->id();
    for (int i = 0; i < 4; ++i) {
        std::this_thread::sleep_for(60ms);
        table.find(id)->record_sent(0, 0, 1);  // a connection sending now and then
    }
    EXPECT_NE(table.find(id), nullptr);
}

}  // namespace
