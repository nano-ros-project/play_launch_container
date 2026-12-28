// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0

#include "play_launch_container/pinned_executor.hpp"

#include <pthread.h>
#include <sched.h>

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <set>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <utility>

#include "rcpputils/scope_exit.hpp"

namespace play_launch_container
{

PinnedExecutor::PinnedExecutor(std::vector<int> cpus)
: rclcpp::executors::MultiThreadedExecutor(rclcpp::ExecutorOptions(), cpus.size()),
  cpus_(std::move(cpus))
{
  if (cpus_.empty()) {
    throw std::invalid_argument("a pinned executor needs at least one CPU");
  }
}

std::optional<std::vector<int>> PinnedExecutor::parse(const std::string & text)
{
  // getline gives no last empty item, so a trailing comma is checked here.
  if (text.empty() || text.back() == ',') {
    return std::nullopt;
  }
  std::vector<int> out;
  std::set<int> seen;
  std::stringstream in(text);
  std::string item;
  while (std::getline(in, item, ',')) {
    if (
      item.empty() || item.find_first_not_of("0123456789") != std::string::npos ||
      item.size() > 5) {
      return std::nullopt;
    }
    const int cpu = std::stoi(item);
    if (cpu >= CPU_SETSIZE || !seen.insert(cpu).second) {
      return std::nullopt;
    }
    out.push_back(cpu);
  }
  if (out.empty()) {
    return std::nullopt;
  }
  return out;
}

void PinnedExecutor::pin(int cpu)
{
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(cpu, &set);
  const int err = pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
  if (err != 0) {
    std::fprintf(
      stderr, "play_launch_container: cannot pin an executor worker to CPU %d: %s\n", cpu,
      std::strerror(err));
    std::fflush(stderr);
    std::_Exit(78);
  }
}

// rclcpp's MultiThreadedExecutor::spin, with each worker pinned before its
// first callback. rclcpp holds its private wait mutex while it starts the
// workers; each worker takes that mutex itself before it waits, so starting
// them without it changes no callback's order.
void PinnedExecutor::spin()
{
  if (spinning.exchange(true)) {
    throw std::runtime_error("spin() called while already spinning");
  }
  RCPPUTILS_SCOPE_EXIT(reset_wait(*this, 0); this->spinning.store(false); cancel_done(*this, 0););
  if (cancelled(*this, 0)) {
    return;
  }
  std::vector<std::thread> threads;
  const size_t last = cpus_.size() - 1;
  for (size_t i = 0; i < last; ++i) {
    threads.emplace_back([this, i]() {
      pin(cpus_[i]);
      run(i);
    });
  }
  pin(cpus_[last]);
  run(last);
  for (auto & t : threads) {
    t.join();
  }
}

std::shared_ptr<rclcpp::Executor> make_pinned_executor()
{
  const char * env = std::getenv(kExecutorCpusEnv);
  if (env == nullptr) {
    return nullptr;
  }
  auto cpus = PinnedExecutor::parse(env);
  if (!cpus) {
    std::fprintf(
      stderr, "play_launch_container: %s=\"%s\" names no CPUs (expected e.g. \"2,3\")\n",
      kExecutorCpusEnv, env);
    std::fflush(stderr);
    std::_Exit(78);
  }
  return std::make_shared<PinnedExecutor>(*cpus);
}

}  // namespace play_launch_container
