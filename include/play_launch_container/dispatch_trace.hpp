// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0

#pragma once

#include <chrono>
#include <cstdint>
#include <mutex>
#include <vector>

namespace play_launch_container
{

/// One step of a PinnedExecutor worker, as a test records it (#572).
///
/// An entity is named by its rcl handle (`rcl_timer_t *`,
/// `rcl_subscription_t *`, ...) or, for a waitable, the waitable itself, on
/// every distribution, so that a skip and the take that follows it name the
/// same entity.
struct DispatchEvent
{
  enum class Kind : uint8_t {
    /// The worker holds the executor's lock and starts to wait for work.
    Wait,
    /// It returns from the wait.
    Woke,
    /// It takes `entity` of `group` to run.
    Take,
    /// The run of `entity` ended, and its group is free again.
    Done,
    /// `entity` was ready, its `group` in use: it was remembered to run first
    /// once the group is free.
    Skip,
    /// `entity` was released: a message to it was published, as a test that
    /// drives the workload records it. The executor never records it.
    Release,
  };
  int64_t ns;
  uint32_t worker;
  Kind kind;
  const void * entity;
  const void * group;
};

/// What the workers of a PinnedExecutor did, in order, for tests. Recording
/// takes a lock, so a run with a trace is slower than one without.
class DispatchTrace
{
public:
  void record(
    uint32_t worker, DispatchEvent::Kind kind, const void * entity = nullptr,
    const void * group = nullptr)
  {
    const int64_t ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                         std::chrono::steady_clock::now().time_since_epoch())
                         .count();
    std::lock_guard<std::mutex> lock(mutex_);
    events_.push_back({ns, worker, kind, entity, group});
  }

  std::vector<DispatchEvent> events() const
  {
    std::lock_guard<std::mutex> lock(mutex_);
    return events_;
  }

private:
  mutable std::mutex mutex_;
  std::vector<DispatchEvent> events_;
};

}  // namespace play_launch_container
