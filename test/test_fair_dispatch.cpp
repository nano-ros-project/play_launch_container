// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0
//
// The dispatch rule PinnedExecutor states as work-conserving (#572,
// ros-contract #172): a ready entity that a busy member of its own mutually
// exclusive group blocks is remembered and runs first once the group is free,
// and no worker waits while a ready entity's group is free. Each test runs
// the fair rule and, where it shows something the stock rule lacks, the stock
// rule beside it as the control.
//
// `PLAY_LAUNCH_DISPATCH_TRACE_DIR`, when set, receives each run's trace as
// `<test>.tsv` (`ns worker kind entity group`), which play_launch replays
// against its model of the rule.

#include <gtest/gtest.h>
#include <sched.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "play_launch_container/dispatch_trace.hpp"
#include "play_launch_container/pinned_executor.hpp"
#include "rclcpp/rclcpp.hpp"
#include "std_msgs/msg/empty.hpp"

using play_launch_container::DispatchEvent;
using play_launch_container::DispatchTrace;
using play_launch_container::PinnedExecutor;
using Kind = DispatchEvent::Kind;
using namespace std::chrono_literals;  // NOLINT

namespace
{
/// Two CPUs the process may run on, read once: a spin pins the thread that
/// calls it, which narrows what it reads after.
std::vector<int> two_cpus()
{
  static const std::vector<int> once = []() {
    cpu_set_t set;
    CPU_ZERO(&set);
    sched_getaffinity(0, sizeof(set), &set);
    std::vector<int> out;
    for (int c = 0; c < CPU_SETSIZE && out.size() < 2; ++c) {
      if (CPU_ISSET(c, &set)) {
        out.push_back(c);
      }
    }
    return out;
  }();
  return once;
}

/// Busy for `d` of the CPU, as a callback that computes.
void burn(std::chrono::nanoseconds d)
{
  const auto end = std::chrono::steady_clock::now() + d;
  while (std::chrono::steady_clock::now() < end) {
  }
}

const char * kind_name(Kind k)
{
  switch (k) {
    case Kind::Wait:
      return "wait";
    case Kind::Woke:
      return "woke";
    case Kind::Take:
      return "take";
    case Kind::Done:
      return "done";
    case Kind::Skip:
      return "skip";
  }
  return "?";
}

void dump(const std::string & name, const std::vector<DispatchEvent> & events)
{
  const char * dir = std::getenv("PLAY_LAUNCH_DISPATCH_TRACE_DIR");
  if (dir == nullptr) {
    return;
  }
  std::ofstream out(std::string(dir) + "/" + name + ".tsv");
  for (const auto & e : events) {
    out << e.ns << '\t' << e.worker << '\t' << kind_name(e.kind) << '\t' << e.entity << '\t'
        << e.group << '\n';
  }
}

/// How many times each worker woke from a wait, against the runs taken.
struct Wakes
{
  size_t woke = 0;
  size_t taken = 0;
};

Wakes wakes(const std::vector<DispatchEvent> & events)
{
  Wakes w;
  for (const auto & e : events) {
    w.woke += e.kind == Kind::Woke;
    w.taken += e.kind == Kind::Take;
  }
  return w;
}

/// The longest stretch, after `from`, in which a worker waited while some
/// group of `groups` was free, given that every group always has a ready
/// entity (each of its timers is due again before its run ends). A group is
/// busy from a take of one of its entities to that run's end.
std::chrono::nanoseconds longest_idle_with_a_free_group(
  const std::vector<DispatchEvent> & events, const std::set<const void *> & groups, int64_t from)
{
  std::map<const void *, int> busy;
  std::set<uint32_t> waiting;
  int64_t since = -1;
  int64_t longest = 0;
  auto any_free = [&]() {
    return std::any_of(groups.begin(), groups.end(), [&](const void * g) { return busy[g] == 0; });
  };
  for (const auto & e : events) {
    const bool was = !waiting.empty() && any_free();
    switch (e.kind) {
      case Kind::Wait:
        waiting.insert(e.worker);
        break;
      case Kind::Woke:
        waiting.erase(e.worker);
        break;
      case Kind::Take:
        busy[e.group] += 1;
        break;
      case Kind::Done:
        busy[e.group] -= 1;
        break;
      case Kind::Skip:
        break;
    }
    const bool is = !waiting.empty() && any_free();
    if (!was && is) {
      since = e.ns;
    } else if (was && !is) {
      if (since >= from) {
        longest = std::max(longest, e.ns - since);
      }
      since = -1;
    }
  }
  return std::chrono::nanoseconds(longest);
}
}  // namespace

class FairDispatch : public ::testing::Test
{
protected:
  static void SetUpTestSuite() { rclcpp::init(0, nullptr); }
  static void TearDownTestSuite() { rclcpp::shutdown(); }
};

/// Teper's shape, as rclcpp#2702 tests it: two 5 ms timers of 20 ms
/// callbacks in one mutually exclusive group, two workers. Each timer is due
/// again whenever the group frees. The stock rule runs the first one every
/// time; the fair one gives each at least a quarter of 20 runs.
TEST_F(FairDispatch, TwoTimersOfOneGroupBothRun)
{
  const auto cpus = two_cpus();
  ASSERT_EQ(cpus.size(), 2u) << "needs two CPUs";
  auto counts = [&](bool fair) {
    auto exec = std::make_shared<PinnedExecutor>(cpus, true, fair);
    DispatchTrace trace;
    exec->set_trace(&trace);
    auto node = std::make_shared<rclcpp::Node>(fair ? "teper_fair" : "teper_stock");
    auto group = node->create_callback_group(rclcpp::CallbackGroupType::MutuallyExclusive);
    std::atomic<int> one{0};
    std::atomic<int> two{0};
    auto tick = [&](std::atomic<int> & n) {
      std::this_thread::sleep_for(20ms);
      n++;
      if (one + two >= 20) {
        exec->cancel();
      }
    };
    auto a = node->create_wall_timer(
      5ms, [&]() { tick(one); }, group);
    auto b = node->create_wall_timer(
      5ms, [&]() { tick(two); }, group);
    exec->add_node(node);
    exec->spin();
    exec->remove_node(node);
    exec->set_trace(nullptr);
    const auto events = trace.events();
    dump(fair ? "teper_fair" : "teper_stock", events);
    if (fair) {
      // No extra wake for a skip: Jazzy's stock rule, without rclcpp#3395,
      // wakes a waiting worker at once and again while the group is busy.
      const auto w = wakes(events);
      EXPECT_LE(w.woke, 3 * w.taken + 1) << w.woke << " wakes for " << w.taken << " runs";
    }
    return std::make_pair(one.load(), two.load());
  };
  const auto fair = counts(true);
  EXPECT_GE(fair.first, 5) << fair.first << " and " << fair.second;
  EXPECT_GE(fair.second, 5) << fair.first << " and " << fair.second;
  // The control: the stock rule starves one of them.
  const auto stock = counts(false);
  EXPECT_LT(std::min(stock.first, stock.second), 5) << stock.first << " and " << stock.second;
}

/// A subscription that gets a message every 100 ms beside an always-ready
/// 5 ms timer of 20 ms callbacks, in one group: every message is taken, and
/// between a message's publication and its take, the timer runs at most
/// twice: the run in progress when it came, and once more if the group freed
/// before the message was seen (the stated count for a group of two).
TEST_F(FairDispatch, AVictimWaitsForAtMostTwoRunsOfItsSibling)
{
  const auto cpus = two_cpus();
  ASSERT_EQ(cpus.size(), 2u) << "needs two CPUs";
  auto exec = std::make_shared<PinnedExecutor>(cpus, true, true);
  DispatchTrace trace;
  exec->set_trace(&trace);
  auto node = std::make_shared<rclcpp::Node>("victim");
  auto group = node->create_callback_group(rclcpp::CallbackGroupType::MutuallyExclusive);
  rclcpp::SubscriptionOptions in_group;
  in_group.callback_group = group;
  std::mutex m;
  std::vector<int64_t> sent;
  std::vector<int64_t> taken;
  auto now = []() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
  };
  auto sub = node->create_subscription<std_msgs::msg::Empty>(
    "victim_topic", rclcpp::QoS(10).reliable(),
    [&](std_msgs::msg::Empty::ConstSharedPtr) {
      std::lock_guard<std::mutex> lock(m);
      taken.push_back(now());
    },
    in_group);
  auto fast = node->create_wall_timer(
    5ms, []() { std::this_thread::sleep_for(20ms); }, group);
  auto talker = std::make_shared<rclcpp::Node>("victim_talker");
  auto pub =
    talker->create_publisher<std_msgs::msg::Empty>("victim_topic", rclcpp::QoS(10).reliable());
  exec->add_node(node);
  std::thread spinner([&]() { exec->spin(); });
  std::this_thread::sleep_for(500ms);
  for (int i = 0; i < 30; ++i) {
    {
      std::lock_guard<std::mutex> lock(m);
      sent.push_back(now());
    }
    pub->publish(std_msgs::msg::Empty());
    std::this_thread::sleep_for(100ms);
  }
  std::this_thread::sleep_for(200ms);
  exec->cancel();
  spinner.join();
  exec->set_trace(nullptr);
  const auto events = trace.events();
  dump("victim", events);
  ASSERT_EQ(taken.size(), sent.size());
  const void * timer = fast->get_timer_handle().get();
  for (size_t i = 0; i < sent.size(); ++i) {
    const auto runs = std::count_if(events.begin(), events.end(), [&](const DispatchEvent & e) {
      return e.kind == Kind::Take && e.entity == timer && e.ns > sent[i] && e.ns < taken[i];
    });
    EXPECT_LE(runs, 2) << "message " << i;
  }
}

/// Contention on every group: three groups of two always-ready timers each,
/// on two workers, so a group is always free and has a ready entity. No
/// worker may wait while one is, beyond the hand-off (the look after a run
/// and the take); and each run wakes the waiting worker at most three times,
/// plus one, which is what ros-contract's pool case charges.
TEST_F(FairDispatch, NoWorkerWaitsWhileAGroupIsFreeAndWakesAreBounded)
{
  const auto cpus = two_cpus();
  ASSERT_EQ(cpus.size(), 2u) << "needs two CPUs";
  auto exec = std::make_shared<PinnedExecutor>(cpus, true, true);
  DispatchTrace trace;
  auto node = std::make_shared<rclcpp::Node>("contention");
  std::vector<rclcpp::CallbackGroup::SharedPtr> groups;
  std::vector<rclcpp::TimerBase::SharedPtr> timers;
  std::atomic<int> runs{0};
  for (int g = 0; g < 3; ++g) {
    groups.push_back(node->create_callback_group(rclcpp::CallbackGroupType::MutuallyExclusive));
    for (int t = 0; t < 2; ++t) {
      timers.push_back(node->create_wall_timer(
        2ms,
        [&]() {
          burn(4ms);
          if (++runs >= 300) {
            exec->cancel();
          }
        },
        groups.back()));
    }
  }
  exec->add_node(node);
  const int64_t start = std::chrono::duration_cast<std::chrono::nanoseconds>(
                          std::chrono::steady_clock::now().time_since_epoch())
                          .count();
  exec->set_trace(&trace);
  exec->spin();
  exec->set_trace(nullptr);
  const auto events = trace.events();
  dump("contention", events);
  std::set<const void *> ids;
  for (const auto & g : groups) {
    ids.insert(g.get());
  }
  // The timers are first due 2 ms in; after that every group has one ready.
  const auto idle = longest_idle_with_a_free_group(events, ids, start + 20'000'000);
  EXPECT_LT(idle, 2ms) << "a worker waited " << idle.count() << " ns with a group free";
  const auto w = wakes(events);
  EXPECT_GT(w.taken, 250u);
  EXPECT_LE(w.woke, 3 * w.taken + 1) << w.woke << " wakes for " << w.taken << " runs";
}
