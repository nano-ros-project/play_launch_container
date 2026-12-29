// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0

#include "play_launch_container/pinned_executor.hpp"

#include <pthread.h>
#include <sched.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <set>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <utility>

#include "rclcpp/node.hpp"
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

PinnedExecutor::~PinnedExecutor()
{
  std::lock_guard<std::mutex> lock(exclusive_mutex_);
  for (auto & e : exclusive_) {
    stop(e);
  }
  exclusive_.clear();
}

size_t PinnedExecutor::callbacks_in(const rclcpp::CallbackGroup & group)
{
  size_t n = 0;
  group.collect_all_ptrs(
    [&n](const rclcpp::SubscriptionBase::SharedPtr &) { ++n; },
    [&n](const rclcpp::ServiceBase::SharedPtr &) { ++n; },
    [&n](const rclcpp::ClientBase::SharedPtr &) { ++n; },
    [&n](const rclcpp::TimerBase::SharedPtr &) { ++n; },
    [&n](const rclcpp::Waitable::SharedPtr &) { ++n; });
  return n;
}

size_t PinnedExecutor::exclusive_threads() const
{
  std::lock_guard<std::mutex> lock(exclusive_mutex_);
  return exclusive_.size();
}

void PinnedExecutor::stop(Exclusive & e)
{
  e.stop->store(true);
  e.executor->cancel();
  if (e.thread.joinable()) {
    e.thread.join();
  }
}

void PinnedExecutor::lower_self()
{
  // #572: this thread is cloned from one at the container's priority, or
  // from another exclusive group's thread (the container node's own group
  // serves LoadNode), and inherits its priority. Until play_launch applies
  // the priority below the workers (on seeing the thread), it would run
  // beside them at their level and delay them. So it takes that priority
  // itself, first: the main thread's, which is a pinned worker at the
  // container's, minus one. Lowering one's own priority needs no privilege.
  // A thread not at a fixed priority, or a main thread at 1 or not at a
  // fixed priority, is left as it is.
  int policy = 0;
  sched_param own{};
  if (pthread_getschedparam(pthread_self(), &policy, &own) != 0) {
    return;
  }
  // The thread whose id is the process's: `sched_*(0)` would be this one.
  const pid_t main_thread = getpid();
  const int main_policy = sched_getscheduler(main_thread);
  sched_param main{};
  if (
    (policy != SCHED_FIFO && policy != SCHED_RR) ||
    (main_policy != SCHED_FIFO && main_policy != SCHED_RR) ||
    sched_getparam(main_thread, &main) != 0 || main.sched_priority <= 1) {
    return;
  }
  sched_param below{};
  below.sched_priority = main.sched_priority - 1;
  if (own.sched_priority > below.sched_priority) {
    pthread_setschedparam(pthread_self(), policy, &below);
  }
}

// #572: a mutually exclusive group of two or more callbacks is given to an
// executor of its own first. rclcpp's `add_node` skips a group another
// executor holds, so the rest of the node enters the pool as before.
void PinnedExecutor::add_node(
  rclcpp::node_interfaces::NodeBaseInterface::SharedPtr node_ptr, bool notify)
{
  static std::atomic<int> next{0};
  std::vector<rclcpp::CallbackGroup::SharedPtr> groups;
  node_ptr->for_each_callback_group([&groups](rclcpp::CallbackGroup::SharedPtr g) {
    if (
      g->type() == rclcpp::CallbackGroupType::MutuallyExclusive &&
      g->automatically_add_to_executor_with_node() &&
      !g->get_associated_with_executor_atomic().load() && callbacks_in(*g) >= 2) {
      groups.push_back(g);
    }
  });
  for (auto & g : groups) {
    Exclusive e;
    e.node = node_ptr;
    e.executor = std::make_shared<rclcpp::executors::SingleThreadedExecutor>();
    e.executor->add_callback_group(g, node_ptr, notify);
    e.stop = std::make_shared<std::atomic<bool>>(false);
    const std::string name = kExclusiveThreadPrefix + std::to_string(next++);
    std::fprintf(
      stderr,
      "play_launch_container: %s%s%s: a mutually exclusive callback "
      "group of %zu callbacks runs "
      "on its own thread (%s), one priority below the pinned "
      "workers, since rclcpp's "
      "multi-threaded executor can starve a callback of such a "
      "group (play_launch #572). To "
      "keep a callback in the pool, give it a callback group of its "
      "own (reentrant, or mutually "
      "exclusive with one callback) and state that in the "
      "contract's `concurrency:`\n",
      node_ptr->get_namespace(), std::string(node_ptr->get_namespace()) == "/" ? "" : "/",
      node_ptr->get_name(), callbacks_in(*g), name.c_str());
    std::fflush(stderr);
    auto executor = e.executor;
    auto stopped = e.stop;
    const std::vector<int> cpus = cpus_;
    e.thread = std::thread([executor, stopped, cpus, name]() {
      pthread_setname_np(pthread_self(), name.substr(0, 15).c_str());
      lower_self();
      cpu_set_t set;
      CPU_ZERO(&set);
      for (int c : cpus) {
        CPU_SET(c, &set);
      }
      const int err = pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
      if (err != 0) {
        std::fprintf(
          stderr, "play_launch_container: cannot confine %s to the pool's CPUs: %s\n", name.c_str(),
          std::strerror(err));
        std::fflush(stderr);
        std::_Exit(78);
      }
      while (!stopped->load() && rclcpp::ok()) {
        executor->spin_once(std::chrono::milliseconds(100));
      }
    });
    std::lock_guard<std::mutex> lock(exclusive_mutex_);
    exclusive_.push_back(std::move(e));
  }
  rclcpp::executors::MultiThreadedExecutor::add_node(node_ptr, notify);
}

void PinnedExecutor::add_node(std::shared_ptr<rclcpp::Node> node_ptr, bool notify)
{
  add_node(node_ptr->get_node_base_interface(), notify);
}

void PinnedExecutor::remove_node(
  rclcpp::node_interfaces::NodeBaseInterface::SharedPtr node_ptr, bool notify)
{
  {
    std::lock_guard<std::mutex> lock(exclusive_mutex_);
    for (auto it = exclusive_.begin(); it != exclusive_.end();) {
      auto owner = it->node.lock();
      if (!owner || owner == node_ptr) {
        stop(*it);
        it = exclusive_.erase(it);
      } else {
        ++it;
      }
    }
  }
  rclcpp::executors::MultiThreadedExecutor::remove_node(node_ptr, notify);
}

void PinnedExecutor::remove_node(std::shared_ptr<rclcpp::Node> node_ptr, bool notify)
{
  remove_node(node_ptr->get_node_base_interface(), notify);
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
      stderr,
      "play_launch_container: %s=\"%s\" names no CPUs (expected "
      "e.g. \"2,3\")\n",
      kExecutorCpusEnv, env);
    std::fflush(stderr);
    std::_Exit(78);
  }
  return std::make_shared<PinnedExecutor>(*cpus);
}

}  // namespace play_launch_container
