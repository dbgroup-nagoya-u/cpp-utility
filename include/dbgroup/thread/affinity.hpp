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

#ifndef CPP_UTILITY_DBGROUP_THREAD_AFFINITY_HPP_
#define CPP_UTILITY_DBGROUP_THREAD_AFFINITY_HPP_

// C++ standard libraries
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <string_view>
#include <vector>

namespace dbgroup::thread
{
/*############################################################################*
 * Global enumerations and types
 *############################################################################*/

/**
 * @brief Policies for pinning threads to logical CPUs.
 *
 * Both policies use physical cores first and their SMT siblings (i.e., the
 * second and later logical CPUs in each physical core) last. On hybrid CPUs,
 * performance cores are used before efficient cores, and the SMT siblings of
 * performance cores are used last.
 */
enum class AffinityPolicy : uint8_t {
  /// @brief Do not pin threads.
  kNone,

  /// @brief Fill a last-level cache (LLC) group, then the next one in the same
  /// NUMA node, and then the next NUMA node.
  kCompact,

  /// @brief Use LLC groups in a round-robin manner, alternating NUMA nodes.
  kScatter,
};

/**
 * @param policy An affinity policy.
 * @return The name of the policy (e.g., `compact`).
 */
auto ToString(              //
    AffinityPolicy policy)  //
    -> std::string_view;

/**
 * @param name The name of an affinity policy (i.e., `none`, `compact`, or
 * `scatter`).
 * @return The policy with the given name if it exists.
 * @note This function is the inverse of `ToString` and is case-sensitive.
 */
auto ParseAffinityPolicy(   //
    std::string_view name)  //
    -> std::optional<AffinityPolicy>;

/**
 * @brief The location of a logical CPU.
 */
struct CPUInfo {
  /// @brief The ID of this logical CPU.
  size_t id{};

  /// @brief The ID of the NUMA node that has this CPU.
  size_t node{};

  /// @brief The ID of the package (i.e., socket) that has this CPU.
  size_t package{};

  /// @brief The ID of the LLC group (the smallest logical CPU sharing the LLC).
  size_t llc{};

  /// @brief The ID of the physical core in the package.
  size_t core{};

  /// @brief The rank of this logical CPU in its physical core (0 for the first
  /// allowed one and 1 or more for its SMT siblings).
  size_t smt_rank{};

  /// @brief A flag for indicating an efficient core of hybrid CPUs.
  bool is_efficient{};
};

/*############################################################################*
 * Global classes
 *############################################################################*/

/**
 * @brief A class for representing the topology of logical CPUs.
 *
 * This class reads the topology from Linux's sysfs, so it is empty on the other
 * platforms. Logical CPUs are restricted to those allowed for the current
 * process (e.g., by `numactl`, `taskset`, or cpusets of containers).
 */
class CPUTopology
{
 public:
  /*##########################################################################*
   * Public constants
   *##########################################################################*/

  /// @brief The default root directory of sysfs devices.
  static constexpr std::string_view kDefaultSysfsRoot = "/sys/devices";

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  CPUTopology() = default;

  CPUTopology(const CPUTopology&) = default;
  CPUTopology(CPUTopology&&) noexcept = default;

  auto operator=(const CPUTopology& obj) -> CPUTopology& = default;
  auto operator=(CPUTopology&&) noexcept -> CPUTopology& = default;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~CPUTopology() = default;

  /*##########################################################################*
   * Public builders
   *##########################################################################*/

  /**
   * @brief Load the topology of logical CPUs.
   *
   * @param sysfs_root The root directory of sysfs devices, which contains
   * `system/cpu`, `system/node`, and `cpu_atom` (for testing).
   * @param allowed Allowed logical CPUs (the CPUs allowed for the current
   * process if empty).
   * @return The topology (empty if it is unavailable).
   * @throw std::runtime_error if a sysfs file has an invalid format.
   */
  [[nodiscard]]
  static auto Load(  //
      const std::filesystem::path& sysfs_root = kDefaultSysfsRoot,
      const std::optional<std::vector<size_t>>& allowed = std::nullopt)  //
      -> CPUTopology;

  /*##########################################################################*
   * Public getters
   *##########################################################################*/

  /**
   * @return Logical CPUs in ascending order of their IDs.
   */
  [[nodiscard]]
  auto
  GetCPUs() const noexcept  //
      -> const std::vector<CPUInfo>&
  {
    return cpus_;
  }

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @brief Compute the order of logical CPUs for pinning threads.
   *
   * The i-th thread should be pinned to `placement[i % placement.size()]`, so
   * oversubscribed threads are assigned in the same order again.
   *
   * @param policy An affinity policy.
   * @return The IDs of logical CPUs (empty for `kNone` or empty topologies).
   */
  [[nodiscard]]
  auto GetPlacement(                //
      AffinityPolicy policy) const  //
      -> std::vector<size_t>;

 private:
  /*##########################################################################*
   * Internal constructors
   *##########################################################################*/

  /**
   * @param cpus Logical CPUs in ascending order of their IDs.
   */
  explicit CPUTopology(  //
      std::vector<CPUInfo> cpus);

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief Logical CPUs in ascending order of their IDs.
  std::vector<CPUInfo> cpus_{};
};

/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @brief Pin the current thread to a logical CPU.
 *
 * This function does nothing on platforms other than Linux.
 *
 * @param cpu_id The ID of a logical CPU.
 * @throw std::system_error if the thread cannot be pinned.
 */
void PinCurrentThread(  //
    size_t cpu_id);

}  // namespace dbgroup::thread

#endif  // CPP_UTILITY_DBGROUP_THREAD_AFFINITY_HPP_
