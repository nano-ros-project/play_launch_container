// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0

#include "play_launch_container/pinned_executor.hpp"

#include <pthread.h>
#include <sched.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <list>
#include <set>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <utility>
#include <variant>

#include "rclcpp/node.hpp"
#include "rcpputils/scope_exit.hpp"

namespace play_launch_container
{

namespace
{
thread_local uint32_t tls_worker = 0;

rclcpp::ExecutorOptions fair_options(const std::atomic<DispatchTrace *> * trace, bool fair)
{
  rclcpp::ExecutorOptions options;
#ifdef PLAY_LAUNCH_DISPATCH_BY_MEMORY_STRATEGY
  if (fair) {
    options.memory_strategy = make_fair_memory_strategy(trace);
  }
#else
  (void)trace;
  (void)fair;
#endif
  return options;
}

/// What names an entity in a trace: its rcl handle, or the waitable.
const void * entity_of(const rclcpp::AnyExecutable & any)
{
  if (any.timer) {
    return any.timer->get_timer_handle().get();
  }
  if (any.subscription) {
    return any.subscription->get_subscription_handle().get();
  }
  if (any.service) {
    return any.service->get_service_handle().get();
  }
  if (any.client) {
    return any.client->get_client_handle().get();
  }
  return any.waitable.get();
}
}  // namespace

uint32_t current_worker() { return tls_worker; }

void set_current_worker(uint32_t worker) { tls_worker = worker; }

PinnedExecutor::PinnedExecutor(std::vector<int> cpus, bool groups_in_pool, bool fair)
: rclcpp::executors::MultiThreadedExecutor(fair_options(&trace_, fair), cpus.size()),
#ifdef PLAY_LAUNCH_DISPATCH_BY_WAIT_RESULT
  blocked_(std::make_unique<Blocked>()),
#endif
  groups_in_pool_(groups_in_pool),
  fair_(fair),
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
  node_ptr->for_each_callback_group([this, &groups](rclcpp::CallbackGroup::SharedPtr g) {
    if (
      !groups_in_pool_ && g->type() == rclcpp::CallbackGroupType::MutuallyExclusive &&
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
      work(static_cast<uint32_t>(i));
    });
  }
  pin(cpus_[last]);
  work(static_cast<uint32_t>(last));
  for (auto & t : threads) {
    t.join();
  }
}

#ifdef PLAY_LAUNCH_DISPATCH_BY_WAIT_RESULT
// rclcpp#2702's `ExecutorImplementation` blocked-entity list, which Jazzy's
// rclcpp does not have: the ready entities skipped because their mutually
// exclusive group was in use, oldest first per group, taken before any other
// entity of the group once it is free. Each skip is recorded in a trace.
struct PinnedExecutor::Blocked
{
  using Entity = std::variant<
    rclcpp::TimerBase::WeakPtr, rclcpp::SubscriptionBase::WeakPtr, rclcpp::ServiceBase::WeakPtr,
    rclcpp::ClientBase::WeakPtr, rclcpp::Waitable::WeakPtr>;

  struct Group
  {
    rclcpp::CallbackGroup::WeakPtr callback_group;
    /// Never empty, oldest first.
    std::deque<Entity> entities;
  };

  /// True if the entity can run now; else it is remembered as blocked.
  template <typename EntityT>
  bool take_or_block(
    const std::shared_ptr<EntityT> & entity,
    const rclcpp::CallbackGroup::SharedPtr & callback_group, DispatchTrace * trace, const void * id)
  {
    auto group = std::find_if(groups.begin(), groups.end(), [&callback_group](const Group & g) {
      return same_owner(g.callback_group, callback_group);
    });
    auto skip = [&]() {
      if (trace != nullptr) {
        trace->record(current_worker(), DispatchEvent::Kind::Skip, id, callback_group.get());
      }
    };
    if (group == groups.end()) {
      if (callback_group->can_be_taken_from()) {
        return true;
      }
      groups.push_back({callback_group, {std::weak_ptr<EntityT>(entity)}});
      skip();
      return false;
    }
    auto is_entity = [&entity](const Entity & blocked) {
      auto weak = std::get_if<std::weak_ptr<EntityT>>(&blocked);
      // Different entities can have the same owner.
      return weak && same_owner(*weak, entity) && weak->lock() == entity;
    };
    auto & entities = group->entities;
    // An entity of the same group that was blocked earlier goes first.
    if (callback_group->can_be_taken_from() && is_entity(entities.front())) {
      entities.pop_front();
      if (entities.empty()) {
        groups.erase(group);
      }
      return true;
    }
    if (std::none_of(entities.begin(), entities.end(), is_entity)) {
      entities.push_back(std::weak_ptr<EntityT>(entity));
      skip();
    }
    return false;
  }

  /// The oldest blocked entity of a group that can be taken from again.
  bool next_blocked(rclcpp::AnyExecutable & any)
  {
    for (auto group = groups.begin(); group != groups.end();) {
      auto callback_group = group->callback_group.lock();
      if (!callback_group) {
        group = groups.erase(group);
        continue;
      }
      if (!callback_group->can_be_taken_from()) {
        ++group;
        continue;
      }
      bool found = false;
      while (!found && !group->entities.empty()) {
        found = std::visit(
          [&any, &callback_group](const auto & weak) {
            return set_executable(any, weak.lock(), *callback_group);
          },
          group->entities.front());
        group->entities.pop_front();
      }
      if (group->entities.empty()) {
        group = groups.erase(group);
      }
      if (found) {
        any.callback_group = callback_group;
        return true;
      }
    }
    return false;
  }

  template <typename T, typename U>
  static bool same_owner(const T & lhs, const U & rhs)
  {
    std::owner_less<> less;
    return !less(lhs, rhs) && !less(rhs, lhs);
  }

  static bool set_executable(
    rclcpp::AnyExecutable & any, rclcpp::TimerBase::SharedPtr timer, const rclcpp::CallbackGroup &)
  {
    if (!timer || !timer->is_ready()) {
      return false;
    }
    any.data = timer->call();
    if (!any.data) {
      // The timer was cancelled or reset in the meantime.
      return false;
    }
    any.timer = std::move(timer);
    return true;
  }

  static bool set_executable(
    rclcpp::AnyExecutable & any, rclcpp::SubscriptionBase::SharedPtr subscription,
    const rclcpp::CallbackGroup &)
  {
    any.subscription = std::move(subscription);
    return any.subscription != nullptr;
  }

  static bool set_executable(
    rclcpp::AnyExecutable & any, rclcpp::ServiceBase::SharedPtr service,
    const rclcpp::CallbackGroup &)
  {
    any.service = std::move(service);
    return any.service != nullptr;
  }

  static bool set_executable(
    rclcpp::AnyExecutable & any, rclcpp::ClientBase::SharedPtr client,
    const rclcpp::CallbackGroup &)
  {
    any.client = std::move(client);
    return any.client != nullptr;
  }

  static bool set_executable(
    rclcpp::AnyExecutable & any, rclcpp::Waitable::SharedPtr waitable,
    const rclcpp::CallbackGroup & callback_group)
  {
    // A waitable can be removed from its group without being destroyed.
    auto is_waitable = [&waitable](const rclcpp::Waitable::SharedPtr & other) {
      return other == waitable;
    };
    if (!waitable || !callback_group.find_waitable_ptrs_if(is_waitable)) {
      return false;
    }
    any.data = waitable->take_data();
    any.waitable = std::move(waitable);
    return true;
  }

  std::list<Group> groups;
};

// rclcpp#2702's `Executor::get_next_ready_executable`, over Jazzy's wait
// result. With its #3395 part: a ready entity of a group in use asks for the
// entities to be collected again, so that the next wait leaves the group out
// and a level-triggered entity does not wake the waiting worker at once
// while its group is busy.
bool PinnedExecutor::next_ready(rclcpp::AnyExecutable & any)
{
  if (!fair_) {
    return get_next_ready_executable(any);
  }
  if (!wait_result_.has_value() || wait_result_->kind() != rclcpp::WaitResultKind::Ready) {
    return false;
  }
  DispatchTrace * trace = trace_.load();
  auto can_be_taken_from = [this, trace](
                             const auto & entity, const void * id,
                             const rclcpp::CallbackGroup::SharedPtr & callback_group) {
    if (!callback_group || !callback_group->can_be_taken_from()) {
      entities_need_rebuild_.store(true);
    }
    return callback_group && blocked_->take_or_block(entity, callback_group, trace, id);
  };
  bool valid = false;
  size_t current_timer_index = 0;
  while (true) {
    auto [timer, timer_index] = wait_result_->peek_next_ready_timer(current_timer_index);
    if (nullptr == timer) {
      break;
    }
    current_timer_index = timer_index;
    auto entity_iter = current_collection_.timers.find(timer->get_timer_handle().get());
    if (entity_iter != current_collection_.timers.end()) {
      auto callback_group = entity_iter->second.callback_group.lock();
      if (!can_be_taken_from(timer, timer->get_timer_handle().get(), callback_group)) {
        // A blocked timer runs from the blocked entities, not this result.
        wait_result_->clear_timer_with_index(current_timer_index);
        current_timer_index++;
        continue;
      }
      wait_result_->clear_timer_with_index(current_timer_index);
      any.data = timer->call();
      if (!any.data) {
        current_timer_index++;
        continue;
      }
      any.timer = timer;
      any.callback_group = callback_group;
      valid = true;
      break;
    }
    current_timer_index++;
  }
  if (!valid) {
    while (auto subscription = wait_result_->next_ready_subscription()) {
      auto entity_iter =
        current_collection_.subscriptions.find(subscription->get_subscription_handle().get());
      if (entity_iter != current_collection_.subscriptions.end()) {
        auto callback_group = entity_iter->second.callback_group.lock();
        if (!can_be_taken_from(
              subscription, subscription->get_subscription_handle().get(), callback_group)) {
          continue;
        }
        any.subscription = subscription;
        any.callback_group = callback_group;
        valid = true;
        break;
      }
    }
  }
  if (!valid) {
    while (auto service = wait_result_->next_ready_service()) {
      auto entity_iter = current_collection_.services.find(service->get_service_handle().get());
      if (entity_iter != current_collection_.services.end()) {
        auto callback_group = entity_iter->second.callback_group.lock();
        if (!can_be_taken_from(service, service->get_service_handle().get(), callback_group)) {
          continue;
        }
        any.service = service;
        any.callback_group = callback_group;
        valid = true;
        break;
      }
    }
  }
  if (!valid) {
    while (auto client = wait_result_->next_ready_client()) {
      auto entity_iter = current_collection_.clients.find(client->get_client_handle().get());
      if (entity_iter != current_collection_.clients.end()) {
        auto callback_group = entity_iter->second.callback_group.lock();
        if (!can_be_taken_from(client, client->get_client_handle().get(), callback_group)) {
          continue;
        }
        any.client = client;
        any.callback_group = callback_group;
        valid = true;
        break;
      }
    }
  }
  if (!valid) {
    while (auto waitable = wait_result_->next_ready_waitable()) {
      auto entity_iter = current_collection_.waitables.find(waitable.get());
      if (entity_iter != current_collection_.waitables.end()) {
        auto callback_group = entity_iter->second.callback_group.lock();
        if (!can_be_taken_from(waitable, waitable.get(), callback_group)) {
          continue;
        }
        any.waitable = waitable;
        any.callback_group = callback_group;
        any.data = waitable->take_data();
        valid = true;
        break;
      }
    }
  }
  if (!valid) {
    valid = blocked_->next_blocked(any);
  }
  if (
    valid && any.callback_group &&
    any.callback_group->type() == rclcpp::CallbackGroupType::MutuallyExclusive) {
    any.callback_group->can_be_taken_from().store(false);
  }
  return valid;
}
#else
// Humble: the executor's own pick, through the fair memory strategy.
bool PinnedExecutor::next_ready(rclcpp::AnyExecutable & any)
{
  // Unfair, the memory strategy is rclcpp's own.
  return get_next_ready_executable(any);
}
#endif

void PinnedExecutor::record(DispatchEvent::Kind kind, const rclcpp::AnyExecutable * any)
{
  DispatchTrace * trace = trace_.load();
  if (trace != nullptr) {
    trace->record(
      tls_worker, kind, any ? entity_of(*any) : nullptr, any ? any->callback_group.get() : nullptr);
  }
}

// rclcpp's `MultiThreadedExecutor::run` with its `get_next_executable`
// written out, so that the pick is the fair one and a trace sees each wait.
void PinnedExecutor::work(uint32_t worker)
{
  tls_worker = worker;
  while (rclcpp::ok(this->context_) && spinning.load()) {
    rclcpp::AnyExecutable any;
    {
      std::lock_guard<std::mutex> lock(work_mutex_);
      if (!rclcpp::ok(this->context_) || !spinning.load()) {
        return;
      }
      if (!next_ready(any)) {
        record(DispatchEvent::Kind::Wait);
        wait_for_work(std::chrono::nanoseconds(-1));
        record(DispatchEvent::Kind::Woke);
        if (!spinning.load() || !next_ready(any)) {
          continue;
        }
      }
      record(DispatchEvent::Kind::Take, &any);
    }
    const bool exclusive = any.callback_group && any.callback_group->type() ==
                                                   rclcpp::CallbackGroupType::MutuallyExclusive;
    execute_any_executable(any);
    record(DispatchEvent::Kind::Done, &any);
#ifdef PLAY_LAUNCH_DISPATCH_BY_WAIT_RESULT
    // Humble's `execute_any_executable` triggers it itself.
    if (exclusive) {
      interrupt_guard_condition_->trigger();
    }
#else
    (void)exclusive;
#endif
    // The run is over: the AnyExecutable's destructor must not mark the
    // group free again later.
    any.callback_group.reset();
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
  const char * groups = std::getenv(kExecutorGroupsEnv);
  return std::make_shared<PinnedExecutor>(
    *cpus, groups != nullptr && std::string(groups) == "pool");
}

}  // namespace play_launch_container
