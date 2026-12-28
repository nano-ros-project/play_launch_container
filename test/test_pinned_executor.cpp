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
