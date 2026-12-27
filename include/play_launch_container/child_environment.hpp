// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0

#ifndef PLAY_LAUNCH_CONTAINER__CHILD_ENVIRONMENT_HPP_
#define PLAY_LAUNCH_CONTAINER__CHILD_ENVIRONMENT_HPP_

#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

namespace play_launch_container
{

/// The extra arguments naming a forked composable's own interception ring
/// (play_launch #421): `"<shm_fd>,<event_fd>"`, the fds as this container
/// holds them (inherited from play_launch), and the composable's model key.
inline constexpr const char * kInterceptionRingArg = "play_launch.interception_ring";
inline constexpr const char * kInterceptionMemberArg = "play_launch.interception_member";

inline constexpr const char * kShmFdVar = "PLAY_LAUNCH_INTERCEPTION_SHM_FD";
inline constexpr const char * kEventFdVar = "PLAY_LAUNCH_INTERCEPTION_EVENT_FD";
inline constexpr const char * kMemberVar = "PLAY_LAUNCH_INTERCEPTION_MEMBER";
/// This container's composables' rings, `"<shm>,<event>;..."` (play_launch
/// #423): inherited by the container, each kept across `exec` only by the
/// composable it is for.
inline constexpr const char * kChildRingsVar = "PLAY_LAUNCH_INTERCEPTION_CHILD_RINGS";

/// Parses `"<shm_fd>,<event_fd>"`; false unless both are non-negative ints.
inline bool parse_ring(const std::string & ring, int & shm_fd, int & event_fd)
{
  const auto comma = ring.find(',');
  if (comma == std::string::npos || comma == 0 || comma + 1 >= ring.size()) {
    return false;
  }
  const auto number = [](const std::string & s, int & out) {
    if (s.empty() || s.size() > 9) {
      return false;
    }
    int v = 0;
    for (char c : s) {
      if (c < '0' || c > '9') {
        return false;
      }
      v = v * 10 + (c - '0');
    }
    out = v;
    return true;
  };
  return number(ring.substr(0, comma), shm_fd) && number(ring.substr(comma + 1), event_fd);
}

/// The non-negative numbers in `text`, separated by `,` or `;`.
inline std::vector<int> parse_fds(const char * text)
{
  std::vector<int> fds;
  if (!text) {
    return fds;
  }
  int v = -1;
  for (const char * c = text;; ++c) {
    if (*c >= '0' && *c <= '9') {
      v = (v < 0 ? 0 : v * 10) + (*c - '0');
      if (v > 99999999) {
        return {};
      }
    } else {
      if (v >= 0) {
        fds.push_back(v);
      }
      v = -1;
      if (*c == '\0') {
        break;
      }
    }
  }
  return fds;
}

/// The interception fds a forked composable must not keep across `exec`
/// (play_launch #423): the container's own ring and its other composables',
/// every one but the composable's own `ring`. Its own stays open, as
/// play_launch left it for the container.
inline std::vector<int> fds_to_drop(
  const char * own_shm, const char * own_event, const char * child_rings, const std::string & ring)
{
  std::vector<int> all = parse_fds(own_shm);
  for (int fd : parse_fds(own_event)) {
    all.push_back(fd);
  }
  for (int fd : parse_fds(child_rings)) {
    all.push_back(fd);
  }
  int shm_fd = -1;
  int event_fd = -1;
  parse_ring(ring, shm_fd, event_fd);
  std::vector<int> drop;
  for (int fd : all) {
    if (fd != shm_fd && fd != event_fd) {
      drop.push_back(fd);
    }
  }
  return drop;
}

/// The environment a forked composable is started with: this process's
/// `parent`, with the interception ring replaced by the composable's own.
///
/// An SPSC ring takes one writer, so a child never keeps the container's:
/// `ring` names the composable's ring, and when it names none (an older
/// play_launch, or another client's LoadNode) the ring variables are removed
/// and the child runs unmonitored rather than as a second writer on the
/// container's ring. `member`, when given, names the composable in what its
/// interceptor reports (`node_identity.tsv`, `endpoints.tsv`).
inline std::vector<std::string> child_environment(
  char * const * parent, const std::string & ring, const std::string & member)
{
  const auto is = [](const char * entry, const char * name) {
    const size_t n = std::strlen(name);
    return std::strncmp(entry, name, n) == 0 && entry[n] == '=';
  };
  int shm_fd = -1;
  int event_fd = -1;
  const bool own_ring = parse_ring(ring, shm_fd, event_fd);
  std::vector<std::string> env;
  for (char * const * e = parent; e && *e; ++e) {
    if (is(*e, kShmFdVar) || is(*e, kEventFdVar) || is(*e, kChildRingsVar)) {
      continue;
    }
    if (!member.empty() && is(*e, kMemberVar)) {
      continue;
    }
    env.emplace_back(*e);
  }
  if (own_ring) {
    env.push_back(std::string(kShmFdVar) + "=" + std::to_string(shm_fd));
    env.push_back(std::string(kEventFdVar) + "=" + std::to_string(event_fd));
  }
  if (!member.empty()) {
    env.push_back(std::string(kMemberVar) + "=" + member);
  }
  return env;
}

}  // namespace play_launch_container

#endif  // PLAY_LAUNCH_CONTAINER__CHILD_ENVIRONMENT_HPP_
