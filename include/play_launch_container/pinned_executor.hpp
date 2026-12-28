// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0

#pragma once

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "rclcpp/executors/multi_threaded_executor.hpp"

namespace play_launch_container
{

/// The variable that names, in order, the CPU each worker of a container's
/// multi-threaded executor is pinned to: `2,3` pins worker 0 to CPU 2 and
/// worker 1 to CPU 3 (play_launch #522). play_launch sets it only for a
/// real-time container whose plan gives it a set of CPUs.
inline constexpr const char * kExecutorCpusEnv = "PLAY_LAUNCH_EXECUTOR_CPUS";

/// `MultiThreadedExecutor` with one worker per CPU it is given, each pinned
/// alone to its CPU before it takes its first callback. rclcpp's own spins
/// the same workers but leaves each free on the process's CPUs. With a worker
/// on a known CPU, play_launch's analysis credits the CPUs the executor runs
/// on (#522); free, it bounds the executor as if it ran on one.
class PinnedExecutor : public rclcpp::executors::MultiThreadedExecutor
{
public:
  explicit PinnedExecutor(std::vector<int> cpus);

  void spin() override;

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

  std::vector<int> cpus_;
};

/// A `PinnedExecutor` when `PLAY_LAUNCH_EXECUTOR_CPUS` names CPUs, else
/// `nullptr`. A value that names none is an error: the process ends, naming
/// it, rather than run unpinned under a plan that assumed pins.
std::shared_ptr<rclcpp::Executor> make_pinned_executor();

}  // namespace play_launch_container
