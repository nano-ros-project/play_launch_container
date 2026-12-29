// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0

#pragma once

#include <atomic>
#include <cstdint>

#include "play_launch_container/dispatch_trace.hpp"
#include "rclcpp/memory_strategy.hpp"

// rclcpp 16 (Humble) picks the next ready entity through the executor's
// memory strategy; from Jazzy on the executor picks it itself, from its wait
// result. PinnedExecutor carries the fair rule both ways (#572).
#if !defined(PLAY_LAUNCH_DISPATCH_BY_MEMORY_STRATEGY) && \
  !defined(PLAY_LAUNCH_DISPATCH_BY_WAIT_RESULT)
#error "the build sets the dispatch of the rclcpp it builds against"
#endif

namespace play_launch_container
{

/// The PinnedExecutor worker the calling thread is, for a trace; 0 elsewhere.
uint32_t current_worker();
void set_current_worker(uint32_t worker);

#ifdef PLAY_LAUNCH_DISPATCH_BY_MEMORY_STRATEGY
/// rclcpp#3417's memory strategy: a handle that was ready while its mutually
/// exclusive group was in use is not waited on again, and is run first, in
/// the order of its skip, once the group is free. A skip is recorded in
/// `*trace` where it is set.
rclcpp::memory_strategy::MemoryStrategy::SharedPtr make_fair_memory_strategy(
  const std::atomic<DispatchTrace *> * trace);
#endif

}  // namespace play_launch_container
