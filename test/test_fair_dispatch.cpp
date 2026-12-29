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
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <random>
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
    case Kind::Release:
      return "release";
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
      case Kind::Release:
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
    auto tick_one = [&]() { tick(one); };
    auto tick_two = [&]() { tick(two); };
    auto a = node->create_wall_timer(5ms, tick_one, group);
    auto b = node->create_wall_timer(5ms, tick_two, group);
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
  auto sleep_20ms = []() { std::this_thread::sleep_for(20ms); };
  auto fast = node->create_wall_timer(5ms, sleep_20ms, group);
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

namespace
{
/// What a run of released jobs shows of a waiting worker and the jobs it
/// could have started. Jobs are matched to takes in order per entity, and a
/// job is startable while its group is free.
struct Startable
{
  /// #172's instant form: the longest stretch in which some worker waited
  /// and some job was startable.
  std::chrono::nanoseconds stretch{0};
  /// #208's per-worker take, for groups of one: the longest a job of a group
  /// of one had been startable (released, and its callback's previous run
  /// over) while a worker waited and it was not taken.
  std::chrono::nanoseconds age{0};
};

Startable startable(const std::vector<DispatchEvent> & events)
{
  std::map<const void *, std::vector<int64_t>> released;
  std::map<const void *, size_t> taken;
  std::map<const void *, const void *> group_of;
  std::map<const void *, std::set<const void *>> members;
  std::map<const void *, int> busy;
  std::map<const void *, int64_t> freed;
  std::set<uint32_t> waiting;
  int64_t since = -1;
  Startable out;
  auto any_startable = [&]() {
    for (const auto & [entity, times] : released) {
      if (taken[entity] < times.size() && busy[group_of[entity]] == 0) {
        return true;
      }
    }
    return false;
  };
  for (const auto & e : events) {
    if (!waiting.empty()) {
      for (const auto & [entity, times] : released) {
        const size_t next = taken[entity];
        const void * g = group_of[entity];
        if (next < times.size() && members[g].size() == 1 && busy[g] == 0) {
          const int64_t ready = std::max(times[next], freed[g]);
          out.age = std::max(out.age, std::chrono::nanoseconds(e.ns - ready));
        }
      }
    }
    switch (e.kind) {
      case Kind::Release:
        released[e.entity].push_back(e.ns);
        group_of[e.entity] = e.group;
        members[e.group].insert(e.entity);
        break;
      case Kind::Wait:
        waiting.insert(e.worker);
        break;
      case Kind::Woke:
        waiting.erase(e.worker);
        break;
      case Kind::Take:
        busy[e.group] += 1;
        if (released.count(e.entity) != 0) {
          taken[e.entity] += 1;
        }
        break;
      case Kind::Done:
        busy[e.group] -= 1;
        freed[e.group] = e.ns;
        break;
      case Kind::Skip:
        break;
    }
    const bool now = !waiting.empty() && any_startable();
    if (now && since < 0) {
      since = e.ns;
    } else if (!now && since >= 0) {
      out.stretch = std::max(out.stretch, std::chrono::nanoseconds(e.ns - since));
      since = -1;
    }
  }
  return out;
}
}  // namespace

/// Jobs with release times, for the replay play_launch pins the rule with
/// (ros-contract #172, #208): six subscriptions on two pinned workers, four
/// of them in groups of one and two sharing a group, each sent messages at
/// random gaps from a seeded generator, each callback computing for a random
/// time. Every message is taken, and no worker waits while a message of a
/// free group waits, past a tolerance for this unprivileged host (the take a
/// case states is the host's figure, never this one).
TEST_F(FairDispatch, AWaitingWorkerLeavesNoStartableJobWaiting)
{
  const auto cpus = two_cpus();
  ASSERT_EQ(cpus.size(), 2u) << "needs two CPUs";
  auto exec = std::make_shared<PinnedExecutor>(cpus, true, true);
  DispatchTrace trace;
  auto node = std::make_shared<rclcpp::Node>("replay_jobs");
  auto shared = node->create_callback_group(rclcpp::CallbackGroupType::MutuallyExclusive);
  constexpr int kTopics = 6;
  constexpr int kMessages = 60;
  std::vector<rclcpp::Subscription<std_msgs::msg::Empty>::SharedPtr> subs;
  std::vector<rclcpp::CallbackGroup::SharedPtr> groups;
  std::atomic<int> handled{0};
  std::mt19937 costs(7);
  std::mutex costs_mutex;
  // When the middleware had each message, on the system clock: the job's
  // release as the executor can see it. A publish's own time would add the
  // middleware's delivery, which is no part of the dispatch.
  std::vector<std::pair<int, int64_t>> arrivals;
  std::mutex arrivals_mutex;
  for (int i = 0; i < kTopics; ++i) {
    groups.push_back(
      i < 4 ? node->create_callback_group(rclcpp::CallbackGroupType::MutuallyExclusive) : shared);
    rclcpp::SubscriptionOptions options;
    options.callback_group = groups.back();
    subs.push_back(node->create_subscription<std_msgs::msg::Empty>(
      "replay_" + std::to_string(i), rclcpp::QoS(kMessages).reliable(),
      [&, i](std_msgs::msg::Empty::ConstSharedPtr, const rclcpp::MessageInfo & info) {
        {
          std::lock_guard<std::mutex> lock(arrivals_mutex);
          arrivals.emplace_back(i, info.get_rmw_message_info().received_timestamp);
        }
        std::chrono::microseconds cost;
        {
          std::lock_guard<std::mutex> lock(costs_mutex);
          cost = std::chrono::microseconds(500 + costs() % 3000);
        }
        burn(cost);
        handled++;
      },
      options));
  }
  auto talker = std::make_shared<rclcpp::Node>("replay_talker");
  std::vector<rclcpp::Publisher<std_msgs::msg::Empty>::SharedPtr> pubs;
  for (int i = 0; i < kTopics; ++i) {
    pubs.push_back(talker->create_publisher<std_msgs::msg::Empty>(
      "replay_" + std::to_string(i), rclcpp::QoS(kMessages).reliable()));
  }
  exec->add_node(node);
  exec->set_trace(&trace);
  std::thread spinner([&]() { exec->spin(); });
  // Let discovery match every pair before the first message.
  std::this_thread::sleep_for(1s);
  std::mt19937 gaps(11);
  for (int m = 0; m < kTopics * kMessages; ++m) {
    const int i = static_cast<int>(gaps() % kTopics);
    pubs[i]->publish(std_msgs::msg::Empty());
    std::this_thread::sleep_for(std::chrono::microseconds(200 + gaps() % 2000));
  }
  for (int i = 0; i < 300 && handled < kTopics * kMessages; ++i) {
    std::this_thread::sleep_for(10ms);
  }
  exec->cancel();
  spinner.join();
  exec->set_trace(nullptr);
  // The releases, on the trace's clock, in among its events.
  const int64_t offset = std::chrono::duration_cast<std::chrono::nanoseconds>(
                           std::chrono::system_clock::now().time_since_epoch() -
                           std::chrono::steady_clock::now().time_since_epoch())
                           .count();
  auto events = trace.events();
  for (const auto & [i, at] : arrivals) {
    events.push_back(
      {at - offset, 0, Kind::Release, subs[i]->get_subscription_handle().get(), groups[i].get()});
  }
  std::stable_sort(
    events.begin(), events.end(), [](const auto & a, const auto & b) { return a.ns < b.ns; });
  dump("replay_jobs", events);
  ASSERT_EQ(arrivals.size(), static_cast<size_t>(kTopics * kMessages));
  EXPECT_EQ(handled.load(), kTopics * kMessages);
  const auto seen = startable(events);
  // The stretch holds the middleware's delivery from its reception to the
  // waiting worker's return, unprivileged and unpinned here: up to about
  // 3 ms on a quiet host. A dispatch that sleeps through a ready entity
  // waits for its next arrival or its group's next end instead, tens of ms
  // in this workload.
  EXPECT_LT(seen.stretch, 5ms) << "a worker waited " << seen.stretch.count()
                               << " ns while a job was startable";
  // Not asserted: how old a startable job of a group of one was while a
  // worker waited. A job that came while every worker was busy is as old as
  // that, so this is no property of the dispatch (ros-contract #208).
  std::fprintf(
    stderr, "replay_jobs: stretch %" PRId64 " ns, age %" PRId64 " ns\n",
    static_cast<int64_t>(seen.stretch.count()), static_cast<int64_t>(seen.age.count()));
  const auto w = wakes(events);
  EXPECT_LE(w.woke, 3 * w.taken + 1) << w.woke << " wakes for " << w.taken << " runs";
}
