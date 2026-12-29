// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0

#pragma once

#include <atomic>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "rclcpp/executors/multi_threaded_executor.hpp"
#include "rclcpp/executors/single_threaded_executor.hpp"

namespace play_launch_container
{

/// The variable that names, in order, the CPU each worker of a container's
/// multi-threaded executor is pinned to: `2,3` pins worker 0 to CPU 2 and
/// worker 1 to CPU 3 (play_launch #522). play_launch sets it only for a
/// real-time container whose plan gives it a set of CPUs.
inline constexpr const char * kExecutorCpusEnv = "PLAY_LAUNCH_EXECUTOR_CPUS";

/// The name prefix of the thread a mutually exclusive group runs on outside
/// the pool (play_launch #572). play_launch gives such threads the
/// container's priority minus one.
inline constexpr const char * kExclusiveThreadPrefix = "pl-excl-";

/// `MultiThreadedExecutor` with one worker per CPU it is given, each pinned
/// alone to its CPU before it takes its first callback. rclcpp's own spins
/// the same workers but leaves each free on the process's CPUs. With a worker
/// on a known CPU, play_launch's analysis credits the CPUs the executor runs
/// on (#522); free, it bounds the executor as if it ran on one.
///
/// A mutually exclusive callback group holding two or more callbacks when its
/// node is added does not enter the pool (play_launch #572). rclcpp's
/// multi-threaded executor drops a ready callback that a busy member of its
/// own group blocks, and can pass it over indefinitely (Teper et al., IEEE
/// TCAD 2024). Such a group runs instead on a thread of its own
/// (`pl-excl-<n>`), a `SingleThreadedExecutor` free on the pool's CPUs, which
/// play_launch runs one priority below the workers so that it never delays
/// them. Every rclcpp node's default group holds its parameter services, so
/// a node keeps a callback in the pool by giving it a group of its own
/// (reentrant, or mutually exclusive with one callback). A group a node
/// creates after it is added goes to the pool as rclcpp adds it.
class PinnedExecutor : public rclcpp::executors::MultiThreadedExecutor
{
public:
  explicit PinnedExecutor(std::vector<int> cpus);
  ~PinnedExecutor() override;

  void spin() override;

  void add_node(
    rclcpp::node_interfaces::NodeBaseInterface::SharedPtr node_ptr, bool notify = true) override;
  void add_node(std::shared_ptr<rclcpp::Node> node_ptr, bool notify = true) override;
  void remove_node(
    rclcpp::node_interfaces::NodeBaseInterface::SharedPtr node_ptr, bool notify = true) override;
  void remove_node(std::shared_ptr<rclcpp::Node> node_ptr, bool notify = true) override;

  /// How many callbacks `group` holds now.
  static size_t callbacks_in(const rclcpp::CallbackGroup & group);

  /// The groups running outside the pool, for tests.
  size_t exclusive_threads() const;

  const std::vector<int> & cpus() const { return cpus_; }

  /// `2,3` as CPUs; `std::nullopt` for anything else (an empty list, a
  /// repeated CPU, a word, a negative number).
  static std::optional<std::vector<int>> parse(const std::string & text);

private:
  /// Pins the calling thread to `cpu`; on failure the process ends, since a
  /// worker left free breaks the plan the analysis bounded.
  static void pin(int cpu);

  /// rclcpp's spin resets its wait result where the executor has one.
  template <typename Self>
  static auto reset_wait(Self & self, int) -> decltype(self.wait_result_.reset())
  {
    self.wait_result_.reset();
  }
  template <typename Self>
  static void reset_wait(Self &, int64_t)
  {
  }
  /// And, where `cancel()` sets a flag of its own, takes it back.
  template <typename Self>
  static auto cancelled(Self & self, int) -> decltype(self.cancel_requested_.load())
  {
    return self.cancel_requested_.load();
  }
  template <typename Self>
  static bool cancelled(Self &, int64_t)
  {
    return false;
  }
  template <typename Self>
  static auto cancel_done(Self & self, int) -> decltype(self.cancel_requested_.store(false))
  {
    self.cancel_requested_.store(false);
  }
  template <typename Self>
  static void cancel_done(Self &, int64_t)
  {
  }

  /// A mutually exclusive group on its own thread.
  struct Exclusive
  {
    std::weak_ptr<rclcpp::node_interfaces::NodeBaseInterface> node;
    std::shared_ptr<rclcpp::executors::SingleThreadedExecutor> executor;
    std::shared_ptr<std::atomic<bool>> stop;
    std::thread thread;
  };

  /// Stops and joins `e`'s thread.
  static void stop(Exclusive & e);

public:
  /// Puts the calling thread one fixed priority below the main thread, a
  /// pinned worker, where both run at a fixed priority and the main thread's
  /// is above 1 (#572): an exclusive group's thread, as it starts.
  static void lower_self();

private:
  std::vector<int> cpus_;
  mutable std::mutex exclusive_mutex_;
  std::vector<Exclusive> exclusive_;
};

/// A `PinnedExecutor` when `PLAY_LAUNCH_EXECUTOR_CPUS` names CPUs, else
/// `nullptr`. A value that names none is an error: the process ends, naming
/// it, rather than run unpinned under a plan that assumed pins.
std::shared_ptr<rclcpp::Executor> make_pinned_executor();

}  // namespace play_launch_container
