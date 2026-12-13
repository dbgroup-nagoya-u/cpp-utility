/*
 * Copyright 2026 Database Group, Nagoya University
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// the corresponding header
#include "dbgroup/thread/affinity.hpp"

// C++ standard libraries
#include <algorithm>
#include <cstddef>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <tuple>
#include <vector>

// external libraries
#include <gtest/gtest.h>
#ifdef __linux__
#include <sched.h>
#endif

namespace dbgroup::thread::test
{
/*############################################################################*
 * Global type aliases
 *############################################################################*/

using IDs = std::vector<size_t>;

/*############################################################################*
 * Utility classes
 *############################################################################*/

/**
 * @brief A class for creating fake sysfs directories.
 */
class FakeSysfs
{
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  FakeSysfs()
      : root_{std::filesystem::path{::testing::TempDir()} / GetUniqueName()}
  {
    std::filesystem::remove_all(root_);
    std::filesystem::create_directories(root_ / "system" / "cpu");
  }

  FakeSysfs(const FakeSysfs&) = delete;
  FakeSysfs(FakeSysfs&&) = delete;

  auto operator=(const FakeSysfs& obj) -> FakeSysfs& = delete;
  auto operator=(FakeSysfs&&) -> FakeSysfs& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~FakeSysfs()
  {
    std::error_code ec{};
    std::filesystem::remove_all(root_, ec);
  }

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @return The root directory of this fake sysfs.
   */
  [[nodiscard]]
  auto
  GetRoot() const  //
      -> const std::filesystem::path&
  {
    return root_;
  }

  /**
   * @brief Add a logical CPU.
   *
   * @param id The ID of the CPU.
   * @param package The ID of its package.
   * @param core The ID of its physical core.
   * @param llc The CPU list sharing its L3 cache (no caches if empty).
   */
  void
  AddCPU(  //
      const size_t id,
      const std::string& package,
      const std::string& core,
      const std::string& llc) const
  {
    const auto& dir = root_ / "system" / "cpu" / ("cpu" + std::to_string(id));
    Write(dir / "topology" / "physical_package_id", package);
    Write(dir / "topology" / "core_id", core);
    if (llc.empty()) return;

    // add L1 data and L2 caches, which must be ignored
    Write(dir / "cache" / "index0" / "level", "1");
    Write(dir / "cache" / "index0" / "type", "Data");
    Write(dir / "cache" / "index0" / "shared_cpu_list", std::to_string(id));
    Write(dir / "cache" / "index2" / "level", "2");
    Write(dir / "cache" / "index2" / "type", "Unified");
    Write(dir / "cache" / "index2" / "shared_cpu_list", std::to_string(id));
    Write(dir / "cache" / "index3" / "level", "3");
    Write(dir / "cache" / "index3" / "type", "Unified");
    Write(dir / "cache" / "index3" / "shared_cpu_list", llc);
  }

  /**
   * @brief Add a NUMA node.
   *
   * @param node The ID of the node.
   * @param cpus The CPU list of the node.
   */
  void
  AddNode(  //
      const size_t node,
      const std::string& cpus) const
  {
    Write(root_ / "system" / "node" / ("node" + std::to_string(node)) / "cpulist", cpus);
    Write(root_ / "system" / "node" / "possible", "0-1");  // must be ignored
  }

  /**
   * @brief Set efficient cores of hybrid CPUs.
   *
   * @param cpus The CPU list of efficient cores.
   */
  void
  SetEfficientCores(  //
      const std::string& cpus) const
  {
    Write(root_ / "cpu_atom" / "cpus", cpus);
  }

 private:
  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @return A unique directory name for the current test.
   */
  static auto
  GetUniqueName()  //
      -> std::string
  {
    const auto* info = ::testing::UnitTest::GetInstance()->current_test_info();
    return std::string{"fake_sysfs_"} + info->test_suite_name() + "_" + info->name();
  }

  /**
   * @param path The path of a file.
   * @param content The content of the file.
   */
  static void
  Write(  //
      const std::filesystem::path& path,
      const std::string& content)
  {
    std::filesystem::create_directories(path.parent_path());
    std::ofstream ofs{path};
    ofs << content << "\n";
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The root directory of this fake sysfs.
  std::filesystem::path root_{};
};

/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @param begin The first ID.
 * @param end The last ID.
 * @return IDs in [begin, end].
 */
auto
Range(  //
    const size_t begin,
    const size_t end)  //
    -> IDs
{
  IDs ids{};
  for (auto id = begin; id <= end; ++id) {
    ids.emplace_back(id);
  }
  return ids;
}

/**
 * @brief Create an AMD-like topology: one NUMA node, two CCXs with four cores
 * each, and SMT siblings 8-15 of cores 0-7.
 */
void
CreateAMDLike(  //
    const FakeSysfs& sysfs)
{
  for (size_t id = 0; id < 16; ++id) {
    const auto core = id % 8;
    sysfs.AddCPU(id, "0", std::to_string(core), (core < 4) ? "0-3,8-11" : "4-7,12-15");
  }
  sysfs.AddNode(0, "0-15");
}

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST(AffinityTest, AMDLikeTopologyIsPlacedByLLCGroups)
{
  const FakeSysfs sysfs{};
  CreateAMDLike(sysfs);
  const auto& topology = CPUTopology::Load(sysfs.GetRoot(), Range(0, 15));

  ASSERT_EQ(topology.GetCPUs().size(), 16);
  EXPECT_EQ(topology.GetCPUs()[5].llc, 4);
  EXPECT_EQ(topology.GetCPUs()[9].smt_rank, 1);
  EXPECT_EQ(topology.GetPlacement(AffinityPolicy::kCompact), Range(0, 15));
  EXPECT_EQ(topology.GetPlacement(AffinityPolicy::kScatter),
            (IDs{0, 4, 1, 5, 2, 6, 3, 7, 8, 12, 9, 13, 10, 14, 11, 15}));
  EXPECT_TRUE(topology.GetPlacement(AffinityPolicy::kNone).empty());
}

TEST(AffinityTest, MultiNodeAMDLikeTopologyAlternatesNodesInScatter)
{
  // two NUMA nodes with two CCXs of two cores each (no SMT)
  const FakeSysfs sysfs{};
  const std::vector<std::string> llcs{"0-1", "0-1", "2-3", "2-3", "4-5", "4-5", "6-7", "6-7"};
  for (size_t id = 0; id < 8; ++id) {
    sysfs.AddCPU(id, "0", std::to_string(id), llcs[id]);
  }
  sysfs.AddNode(0, "0-3");
  sysfs.AddNode(1, "4-7");
  const auto& topology = CPUTopology::Load(sysfs.GetRoot(), Range(0, 7));

  EXPECT_EQ(topology.GetCPUs()[6].node, 1);
  EXPECT_EQ(topology.GetPlacement(AffinityPolicy::kCompact), Range(0, 7));
  EXPECT_EQ(topology.GetPlacement(AffinityPolicy::kScatter), (IDs{0, 4, 2, 6, 1, 5, 3, 7}));
}

TEST(AffinityTest, IntelLikeTopologyFillsSocketsInCompact)
{
  // two sockets whose CPU IDs interleave, and SMT siblings 8-15 of cores 0-7
  const FakeSysfs sysfs{};
  for (size_t id = 0; id < 16; ++id) {
    const auto package = id % 2;
    sysfs.AddCPU(id, std::to_string(package), std::to_string((id % 8) / 2),
                 (package == 0) ? "0,2,4,6,8,10,12,14" : "1,3,5,7,9,11,13,15");
  }
  sysfs.AddNode(0, "0,2,4,6,8,10,12,14");
  sysfs.AddNode(1, "1,3,5,7,9,11,13,15");
  const auto& topology = CPUTopology::Load(sysfs.GetRoot(), Range(0, 15));

  EXPECT_EQ(topology.GetPlacement(AffinityPolicy::kCompact),
            (IDs{0, 2, 4, 6, 1, 3, 5, 7, 8, 10, 12, 14, 9, 11, 13, 15}));
  EXPECT_EQ(topology.GetPlacement(AffinityPolicy::kScatter), Range(0, 15));
}

TEST(AffinityTest, HybridTopologyUsesPerformanceCoresFirst)
{
  // performance cores 0-3 with adjacent SMT siblings and efficient cores 8-11
  const FakeSysfs sysfs{};
  for (size_t id = 0; id < 8; ++id) {
    sysfs.AddCPU(id, "0", std::to_string(id / 2), "0-11");
  }
  for (size_t id = 8; id < 12; ++id) {
    sysfs.AddCPU(id, "0", std::to_string(id), "0-11");
  }
  sysfs.SetEfficientCores("8-11");
  const auto& topology = CPUTopology::Load(sysfs.GetRoot(), Range(0, 11));

  EXPECT_TRUE(topology.GetCPUs()[8].is_efficient);
  const IDs expected{0, 2, 4, 6, 8, 9, 10, 11, 1, 3, 5, 7};
  EXPECT_EQ(topology.GetPlacement(AffinityPolicy::kCompact), expected);
  EXPECT_EQ(topology.GetPlacement(AffinityPolicy::kScatter), expected);
}

TEST(AffinityTest, PackagesAreUsedAsLLCGroupsWithoutCaches)
{
  const FakeSysfs sysfs{};
  for (size_t id = 0; id < 4; ++id) {
    sysfs.AddCPU(id, std::to_string(id / 2), std::to_string(id % 2), "");
  }
  const auto& topology = CPUTopology::Load(sysfs.GetRoot(), Range(0, 3));

  EXPECT_EQ(topology.GetCPUs()[3].llc, 2);
  EXPECT_EQ(topology.GetCPUs()[3].node, 0);
  EXPECT_EQ(topology.GetPlacement(AffinityPolicy::kCompact), Range(0, 3));
  EXPECT_EQ(topology.GetPlacement(AffinityPolicy::kScatter), (IDs{0, 2, 1, 3}));
}

TEST(AffinityTest, OnlyAllowedCPUsArePlaced)
{
  const FakeSysfs sysfs{};
  CreateAMDLike(sysfs);
  const auto& topology = CPUTopology::Load(sysfs.GetRoot(), IDs{11, 10, 9, 8, 5, 4, 4});

  // SMT siblings become the first logical CPUs if their cores are disallowed
  ASSERT_EQ(topology.GetCPUs().size(), 6);
  EXPECT_EQ(topology.GetCPUs()[2].smt_rank, 0);
  EXPECT_EQ(topology.GetPlacement(AffinityPolicy::kCompact), (IDs{8, 9, 10, 11, 4, 5}));
  EXPECT_EQ(topology.GetPlacement(AffinityPolicy::kScatter), (IDs{8, 4, 9, 5, 10, 11}));
}

TEST(AffinityTest, UnavailableTopologyIsEmpty)
{
  const FakeSysfs sysfs{};
  EXPECT_TRUE(CPUTopology::Load(sysfs.GetRoot() / "missing", Range(0, 3)).GetCPUs().empty());
  EXPECT_TRUE(CPUTopology::Load(sysfs.GetRoot(), IDs{}).GetCPUs().empty());
  EXPECT_TRUE(CPUTopology{}.GetPlacement(AffinityPolicy::kCompact).empty());
}

TEST(AffinityTest, InvalidSysfsFilesThrowExceptions)
{
  const FakeSysfs sysfs{};
  sysfs.AddCPU(0, "0", "invalid", "0");
  EXPECT_THROW(std::ignore = CPUTopology::Load(sysfs.GetRoot(), IDs{0}), std::runtime_error);
  sysfs.AddCPU(1, "0", "1", "3-1");
  EXPECT_THROW(std::ignore = CPUTopology::Load(sysfs.GetRoot(), IDs{1}), std::runtime_error);
}

TEST(AffinityTest, PoliciesHaveNames)
{
  EXPECT_EQ(ToString(AffinityPolicy::kNone), "none");
  EXPECT_EQ(ToString(AffinityPolicy::kCompact), "compact");
  EXPECT_EQ(ToString(AffinityPolicy::kScatter), "scatter");
}

TEST(AffinityTest, PoliciesAreParsedFromTheirNames)
{
  for (const auto policy :
       {AffinityPolicy::kNone, AffinityPolicy::kCompact, AffinityPolicy::kScatter}) {
    EXPECT_EQ(ParseAffinityPolicy(ToString(policy)), policy);
  }
  EXPECT_FALSE(ParseAffinityPolicy(""));
  EXPECT_FALSE(ParseAffinityPolicy("Compact"));
  EXPECT_FALSE(ParseAffinityPolicy("kCompact"));
  EXPECT_FALSE(ParseAffinityPolicy("compact "));
}

#ifdef __linux__
TEST(AffinityTest, ThreadsArePinnedToAllowedCPUs)
{
  const auto& topology = CPUTopology::Load();
  ASSERT_FALSE(topology.GetCPUs().empty());
  for (const auto policy : {AffinityPolicy::kCompact, AffinityPolicy::kScatter}) {
    auto placement = topology.GetPlacement(policy);
    ASSERT_EQ(placement.size(), topology.GetCPUs().size());

    // each thread runs on its CPU
    for (const auto id : placement) {
      int cur = -1;
      std::thread{[&] {
        PinCurrentThread(id);
        cur = sched_getcpu();
      }}.join();
      EXPECT_EQ(cur, static_cast<int>(id));
    }

    // a placement is a permutation of allowed CPUs
    std::ranges::sort(placement);
    for (size_t i = 0; i < placement.size(); ++i) {
      EXPECT_EQ(placement[i], topology.GetCPUs()[i].id);
    }
  }
}

TEST(AffinityTest, InvalidCPUsCannotBePinned)
{
  std::thread{[] { EXPECT_THROW(PinCurrentThread(1'000'000), std::system_error); }}.join();
}
#endif

}  // namespace dbgroup::thread::test
