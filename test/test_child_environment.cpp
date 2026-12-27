// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0

#include <gtest/gtest.h>

#include <algorithm>
#include <string>
#include <vector>

#include "play_launch_container/child_environment.hpp"

using play_launch_container::child_environment;
using play_launch_container::fds_to_drop;
using play_launch_container::parse_ring;

namespace
{

std::vector<std::string> env_of(
  std::vector<std::string> parent, const std::string & ring, const std::string & member)
{
  std::vector<char *> p;
  for (auto & e : parent) {
    p.push_back(e.data());
  }
  p.push_back(nullptr);
  auto env = child_environment(p.data(), ring, member);
  std::sort(env.begin(), env.end());
  return env;
}

const std::vector<std::string> kContainer = {
  "HOME=/home/u",
  "LD_PRELOAD=/x/libplay_launch_interception.so",
  "PLAY_LAUNCH_INTERCEPTION_SHM_FD=7",
  "PLAY_LAUNCH_INTERCEPTION_EVENT_FD=8",
  "PLAY_LAUNCH_INTERCEPTION_MEMBER=/control/control_container",
  "PLAY_LAUNCH_INTERCEPTION_SHM_FD_X=keep",
  "PLAY_LAUNCH_INTERCEPTION_CHILD_RINGS=21,22;23,24",
};

}  // namespace

// play_launch #421: a forked composable writes into a ring of its own, under
// its own name, never into the container's.
TEST(ChildEnvironment, a_composable_gets_its_own_ring_and_name)
{
  auto env = env_of(kContainer, "21,22", "/control/vehicle_cmd_gate");
  std::vector<std::string> want = {
    "HOME=/home/u",
    "LD_PRELOAD=/x/libplay_launch_interception.so",
    "PLAY_LAUNCH_INTERCEPTION_EVENT_FD=22",
    "PLAY_LAUNCH_INTERCEPTION_MEMBER=/control/vehicle_cmd_gate",
    "PLAY_LAUNCH_INTERCEPTION_SHM_FD=21",
    "PLAY_LAUNCH_INTERCEPTION_SHM_FD_X=keep",
  };
  EXPECT_EQ(env, want);
}

// A load naming no ring leaves the child with none: unmonitored, not a
// second writer on the container's ring.
TEST(ChildEnvironment, a_load_without_a_ring_drops_the_containers)
{
  auto env = env_of(kContainer, "", "");
  std::vector<std::string> want = {
    "HOME=/home/u",
    "LD_PRELOAD=/x/libplay_launch_interception.so",
    "PLAY_LAUNCH_INTERCEPTION_MEMBER=/control/control_container",
    "PLAY_LAUNCH_INTERCEPTION_SHM_FD_X=keep",
  };
  EXPECT_EQ(env, want);
  // A malformed ring is no ring.
  EXPECT_EQ(env_of(kContainer, "21", ""), want);
  EXPECT_EQ(env_of(kContainer, "a,22", ""), want);
}

TEST(ChildEnvironment, a_ring_is_two_numbers)
{
  int s = -1, e = -1;
  EXPECT_TRUE(parse_ring("3,4", s, e));
  EXPECT_EQ(s, 3);
  EXPECT_EQ(e, 4);
  EXPECT_FALSE(parse_ring(",4", s, e));
  EXPECT_FALSE(parse_ring("3,", s, e));
  EXPECT_FALSE(parse_ring("-3,4", s, e));
  EXPECT_FALSE(parse_ring("3,4,5", s, e));
}

// play_launch #423: a composable keeps its own ring's fds across exec and no
// other ring's: not the container's, not its siblings'.
TEST(ChildEnvironment, a_composable_keeps_only_its_own_ring_fds)
{
  EXPECT_EQ(fds_to_drop("7", "8", "21,22;23,24", "21,22"), (std::vector<int>{7, 8, 23, 24}));
  EXPECT_EQ(fds_to_drop("7", "8", "21,22;23,24", ""), (std::vector<int>{7, 8, 21, 22, 23, 24}));
  EXPECT_EQ(fds_to_drop(nullptr, nullptr, nullptr, ""), (std::vector<int>{}));
}
