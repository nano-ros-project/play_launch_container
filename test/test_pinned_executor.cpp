// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0

#include <gtest/gtest.h>
#include <pthread.h>
#include <sched.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <set>
#include <thread>
#include <vector>

#include "play_launch_container/pinned_executor.hpp"
#include "rclcpp/rclcpp.hpp"

using play_launch_container::PinnedExecutor;
using namespace std::chrono_literals;  // NOLINT

namespace
{
/// The CPUs this process may run on, in order.
std::vector<int> own_cpus()
{
  cpu_set_t set;
  CPU_ZERO(&set);
  sched_getaffinity(0, sizeof(set), &set);
  std::vector<int> out;
  for (int c = 0; c < CPU_SETSIZE; ++c) {
    if (CPU_ISSET(c, &set)) {
      out.push_back(c);
    }
  }
  return out;
}

/// The calling thread's CPUs.
std::set<int> my_cpus()
{
  cpu_set_t set;
  CPU_ZERO(&set);
  pthread_getaffinity_np(pthread_self(), sizeof(set), &set);
  std::set<int> out;
  for (int c = 0; c < CPU_SETSIZE; ++c) {
    if (CPU_ISSET(c, &set)) {
      out.insert(c);
    }
  }
  return out;
}
}  // namespace

class Pinned : public ::testing::Test
{
protected:
  static void SetUpTestSuite() { rclcpp::init(0, nullptr); }
  static void TearDownTestSuite() { rclcpp::shutdown(); }
};

TEST_F(Pinned, ParsesAListOfDistinctCpus)
{
  EXPECT_EQ(PinnedExecutor::parse("2,3"), (std::vector<int>{2, 3}));
  EXPECT_EQ(PinnedExecutor::parse("5"), (std::vector<int>{5}));
  for (const char * bad : {"", ",", "2,", "2,2", "a", "-1", "2, 3", "1000000"}) {
    EXPECT_FALSE(PinnedExecutor::parse(bad).has_value()) << bad;
  }
}

/// Each callback runs on a worker pinned alone to one of the executor's CPUs,
/// and with two CPUs and callbacks that overlap, both workers take some.
TEST_F(Pinned, EachWorkerRunsAloneOnItsCpu)
{
  auto cpus = own_cpus();
  ASSERT_FALSE(cpus.empty());
  cpus.resize(std::min<size_t>(cpus.size(), 2));
  auto exec = std::make_shared<PinnedExecutor>(cpus);
  auto node = std::make_shared<rclcpp::Node>("pinned_test");
  auto group = node->create_callback_group(rclcpp::CallbackGroupType::Reentrant);
  std::mutex m;
  std::set<std::set<int>> seen;
  std::atomic<int> runs{0};
  auto body = [&]() {
    {
      std::lock_guard<std::mutex> lock(m);
      seen.insert(my_cpus());
    }
    std::this_thread::sleep_for(20ms);
    ++runs;
  };
  auto t1 = node->create_wall_timer(5ms, body, group);
  auto t2 = node->create_wall_timer(5ms, body, group);
  exec->add_node(node);
  std::thread spinner([&]() { exec->spin(); });
  for (int i = 0; i < 300 && runs < 40; ++i) {
    std::this_thread::sleep_for(10ms);
  }
  exec->cancel();
  spinner.join();
  ASSERT_GE(runs.load(), 40);
  std::set<std::set<int>> want;
  for (int c : cpus) {
    want.insert(std::set<int>{c});
  }
  EXPECT_EQ(seen, want);
}

/// `cancel()` ends the spin, and the executor spins again after it.
TEST_F(Pinned, CancelEndsTheSpinAndItSpinsAgain)
{
  auto exec = std::make_shared<PinnedExecutor>(std::vector<int>{own_cpus().front()});
  auto node = std::make_shared<rclcpp::Node>("pinned_cancel");
  std::atomic<int> runs{0};
  auto t = node->create_wall_timer(2ms, [&]() { ++runs; });
  exec->add_node(node);
  for (int round = 0; round < 2; ++round) {
    const int before = runs;
    std::thread spinner([&]() { exec->spin(); });
    for (int i = 0; i < 200 && runs < before + 5; ++i) {
      std::this_thread::sleep_for(5ms);
    }
    exec->cancel();
    spinner.join();
    EXPECT_GE(runs.load(), before + 5) << "round " << round;
  }
}

namespace
{
/// The calling thread's name.
std::string my_name()
{
  char name[16] = {0};
  pthread_getname_np(pthread_self(), name, sizeof(name));
  return name;
}
}  // namespace

/// #572: a node's default group holds its parameter services, so a timer in
/// it is in a mutually exclusive group of several callbacks. That group runs
/// on a thread of its own, named for play_launch and free on the pool's
/// CPUs, never on a pinned worker.
TEST_F(Pinned, AnExclusiveGroupOfSeveralCallbacksRunsOutsideThePool)
{
  auto cpus = own_cpus();
  cpus.resize(std::min<size_t>(cpus.size(), 2));
  auto exec = std::make_shared<PinnedExecutor>(cpus);
  auto node = std::make_shared<rclcpp::Node>("pinned_default_group");
  std::mutex m;
  std::set<std::string> names;
  std::set<std::set<int>> where;
  std::atomic<int> runs{0};
  auto t = node->create_wall_timer(2ms, [&]() {
    {
      std::lock_guard<std::mutex> lock(m);
      names.insert(my_name());
      where.insert(my_cpus());
    }
    ++runs;
  });
  exec->add_node(node);
  EXPECT_EQ(exec->exclusive_threads(), 1u);
  std::thread spinner([&]() { exec->spin(); });
  for (int i = 0; i < 200 && runs < 10; ++i) {
    std::this_thread::sleep_for(5ms);
  }
  exec->cancel();
  spinner.join();
  ASSERT_GE(runs.load(), 10);
  ASSERT_EQ(names.size(), 1u);
  EXPECT_EQ(names.begin()->rfind("pl-excl-", 0), 0u) << *names.begin();
  EXPECT_EQ(where, (std::set<std::set<int>>{std::set<int>(cpus.begin(), cpus.end())}));
  exec->remove_node(node);
  EXPECT_EQ(exec->exclusive_threads(), 0u);
}

/// A callback in a group of its own stays in the pool: a mutually exclusive
/// group with one callback, or a reentrant one. The default group, now
/// holding only the parameter services, is the one that leaves.
TEST_F(Pinned, ACallbackInAGroupOfItsOwnStaysInThePool)
{
  auto cpus = own_cpus();
  cpus.resize(1);
  for (auto type :
       {rclcpp::CallbackGroupType::MutuallyExclusive, rclcpp::CallbackGroupType::Reentrant}) {
    auto exec = std::make_shared<PinnedExecutor>(cpus);
    auto node = std::make_shared<rclcpp::Node>("pinned_own_group");
    auto group = node->create_callback_group(type);
    std::set<std::string> names;
    std::mutex m;
    std::atomic<int> runs{0};
    auto t = node->create_wall_timer(
      2ms,
      [&]() {
        {
          std::lock_guard<std::mutex> lock(m);
          names.insert(my_name());
        }
        ++runs;
      },
      group);
    exec->add_node(node);
    EXPECT_EQ(exec->exclusive_threads(), 1u) << "the parameter services' group";
    std::thread spinner([&]() { exec->spin(); });
    for (int i = 0; i < 200 && runs < 10; ++i) {
      std::this_thread::sleep_for(5ms);
    }
    exec->cancel();
    spinner.join();
    ASSERT_GE(runs.load(), 10);
    for (const auto & n : names) {
      EXPECT_NE(n.rfind("pl-excl-", 0), 0u) << n;
    }
  }
}

/// Two timers in one mutually exclusive group of the node's own leave the
/// pool too, on a thread of their own beside the default group's. (The
/// default group holds callbacks of rclcpp's own even with no parameter
/// services: the `/parameter_events` subscription its time source makes, and
/// that subscription's QoS event.)
TEST_F(Pinned, EachExclusiveGroupOfSeveralGetsAThread)
{
  auto exec = std::make_shared<PinnedExecutor>(std::vector<int>{own_cpus().front()});
  auto node = std::make_shared<rclcpp::Node>(
    "pinned_two", rclcpp::NodeOptions().start_parameter_services(false));
  EXPECT_GE(
    PinnedExecutor::callbacks_in(*node->get_node_base_interface()->get_default_callback_group()),
    2u);
  auto group = node->create_callback_group(rclcpp::CallbackGroupType::MutuallyExclusive);
  auto noop = []() {};
  auto a = node->create_wall_timer(2ms, noop, group);
  EXPECT_EQ(PinnedExecutor::callbacks_in(*group), 1u);
  auto b = node->create_wall_timer(2ms, noop, group);
  EXPECT_EQ(PinnedExecutor::callbacks_in(*group), 2u);
  exec->add_node(node);
  EXPECT_EQ(exec->exclusive_threads(), 2u);
  exec->remove_node(node);
  EXPECT_EQ(exec->exclusive_threads(), 0u);
}

/// #572: a thread that lowers itself goes to one fixed priority below the
/// main thread, with no privilege, from the main thread's priority or above
/// it; one not at a fixed priority is left as it is.
TEST_F(Pinned, AThreadLowersItselfBelowTheMainThread)
{
  sched_param param{};
  param.sched_priority = 10;
  if (pthread_setschedparam(pthread_self(), SCHED_FIFO, &param) != 0) {
    GTEST_SKIP() << "cannot set SCHED_FIFO here (no CAP_SYS_NICE)";
  }
  for (int start : {10, 9}) {
    std::thread t([start]() {
      sched_param p{};
      p.sched_priority = start;
      pthread_setschedparam(pthread_self(), SCHED_FIFO, &p);
      PinnedExecutor::lower_self();
      int policy = 0;
      pthread_getschedparam(pthread_self(), &policy, &p);
      EXPECT_EQ(policy, SCHED_FIFO);
      EXPECT_EQ(p.sched_priority, 9) << "from " << start;
    });
    t.join();
  }
  param.sched_priority = 0;
  pthread_setschedparam(pthread_self(), SCHED_OTHER, &param);
  std::thread other([]() {
    PinnedExecutor::lower_self();
    EXPECT_EQ(sched_getscheduler(0), SCHED_OTHER);
  });
  other.join();
}
