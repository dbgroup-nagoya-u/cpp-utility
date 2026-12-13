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
#include <cerrno>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <tuple>
#include <utility>
#include <vector>

// external libraries
#ifdef __linux__
#include <pthread.h>
#include <sched.h>
#endif

namespace dbgroup::thread
{
namespace
{
/*############################################################################*
 * Local constants
 *############################################################################*/

#ifdef __linux__
/// @brief The initial number of logical CPUs for retrieving CPU sets (i.e.,
/// `CPU_SETSIZE` of glibc).
constexpr size_t kInitialCPUNum = 1024;

/// @brief A sanity limit of CPU IDs to avoid unbounded allocation.
constexpr size_t kCPUIDLimit = size_t{1} << 22U;
#endif

/*############################################################################*
 * Local utilities for parsing sysfs
 *############################################################################*/

/**
 * @param path The path of a file.
 * @return The first line of the file without trailing whitespace (empty if the
 * file cannot be read).
 */
auto
ReadLine(                               //
    const std::filesystem::path& path)  //
    -> std::optional<std::string>
{
  std::ifstream ifs{path};
  std::string line{};
  if (!ifs || !std::getline(ifs, line)) return std::nullopt;
  while (!line.empty() && (line.back() == ' ' || line.back() == '\n' || line.back() == '\r')) {
    line.pop_back();
  }
  return line;
}

/**
 * @param str A string.
 * @param path The path of the source file for error messages.
 * @return The parsed non-negative integer (empty if it is negative).
 * @throw std::runtime_error if the string is not an integer.
 */
auto
ParseInt(  //
    const std::string_view str,
    const std::filesystem::path& path)  //
    -> std::optional<size_t>
{
  int64_t val{};
  const auto* end = str.data() + str.size();
  const auto [ptr, ec] = std::from_chars(str.data(), end, val);
  if (ec != std::errc{} || ptr != end) {
    throw std::runtime_error{"Invalid integer in " + path.string() + ": " + std::string{str}};
  }
  if (val < 0) return std::nullopt;  // e.g., unknown package IDs in some VMs
  return static_cast<size_t>(val);
}

/**
 * @param path The path of a file.
 * @return The non-negative integer in the file (empty if it is unavailable).
 * @throw std::runtime_error if the file does not have an integer.
 */
auto
ReadInt(                                //
    const std::filesystem::path& path)  //
    -> std::optional<size_t>
{
  const auto& line = ReadLine(path);
  if (!line.has_value()) return std::nullopt;
  return ParseInt(*line, path);
}

/**
 * @param path The path of a file that has a CPU list (e.g., `0-3,8-11`).
 * @return The IDs of logical CPUs in the file (empty if it is unavailable).
 * @throw std::runtime_error if the file has an invalid format.
 */
auto
ReadCPUList(                            //
    const std::filesystem::path& path)  //
    -> std::vector<size_t>
{
  std::vector<size_t> ids{};
  const auto& line = ReadLine(path);
  if (!line.has_value()) return ids;

  std::string_view rest{*line};
  while (!rest.empty()) {
    const auto comma = rest.find(',');
    const auto range = rest.substr(0, comma);
    rest = (comma == std::string_view::npos) ? std::string_view{} : rest.substr(comma + 1);

    const auto hyphen = range.find('-');
    const auto begin = ParseInt(range.substr(0, hyphen), path);
    const auto end = (hyphen == std::string_view::npos) ? begin  //
                                                        : ParseInt(range.substr(hyphen + 1), path);
    if (!begin.has_value() || !end.has_value() || *end < *begin) {
      throw std::runtime_error{"Invalid CPU list in " + path.string() + ": " + *line};
    }
    for (auto id = *begin; id <= *end; ++id) {
      ids.emplace_back(id);
    }
  }
  return ids;
}

/**
 * @param cpu_dir The sysfs directory of a logical CPU.
 * @return The smallest logical CPU sharing the last-level unified cache (empty
 * if cache information is unavailable).
 */
auto
FindLLC(                                   //
    const std::filesystem::path& cpu_dir)  //
    -> std::optional<size_t>
{
  const auto& cache_dir = cpu_dir / "cache";
  std::error_code ec{};
  if (!std::filesystem::is_directory(cache_dir, ec)) return std::nullopt;

  size_t max_level = 0;
  std::optional<size_t> llc{};
  for (const auto& entry : std::filesystem::directory_iterator{cache_dir}) {
    if (!entry.path().filename().string().starts_with("index")) continue;
    if (ReadLine(entry.path() / "type").value_or("") != "Unified") continue;
    const auto level = ReadInt(entry.path() / "level").value_or(0);
    if (level <= max_level) continue;

    const auto& shared = ReadCPUList(entry.path() / "shared_cpu_list");
    if (shared.empty()) continue;
    max_level = level;
    llc = *std::ranges::min_element(shared);
  }
  return llc;
}

/**
 * @param node_dir The sysfs directory of NUMA nodes.
 * @return A map from logical CPUs to their NUMA nodes.
 */
auto
ReadNodes(                                  //
    const std::filesystem::path& node_dir)  //
    -> std::map<size_t, size_t>
{
  std::map<size_t, size_t> nodes{};
  std::error_code ec{};
  if (!std::filesystem::is_directory(node_dir, ec)) return nodes;

  for (const auto& entry : std::filesystem::directory_iterator{node_dir}) {
    const auto& name = entry.path().filename().string();
    if (!name.starts_with("node") || name.size() == 4) continue;
    if (!std::ranges::all_of(name.substr(4), [](const char c) { return c >= '0' && c <= '9'; })) {
      continue;  // e.g., `node/possible`
    }
    const auto node = ParseInt(std::string_view{name}.substr(4), entry.path());
    for (const auto id : ReadCPUList(entry.path() / "cpulist")) {
      nodes[id] = node.value_or(0);
    }
  }
  return nodes;
}

/*############################################################################*
 * Local utilities for CPU sets
 *############################################################################*/

#ifdef __linux__
/**
 * @brief A deleter for dynamically allocated CPU sets.
 */
struct CPUSetDeleter {
  void
  operator()(  //
      cpu_set_t* set) const noexcept
  {
    CPU_FREE(set);
  }
};

/// @brief A dynamically allocated CPU set.
using CPUSetPtr = std::unique_ptr<cpu_set_t, CPUSetDeleter>;

/**
 * @param cpu_num The number of logical CPUs that a CPU set can hold.
 * @return An empty CPU set.
 * @throw std::bad_alloc if a CPU set cannot be allocated.
 */
auto
AllocateCPUSet(            //
    const size_t cpu_num)  //
    -> CPUSetPtr
{
  CPUSetPtr set{CPU_ALLOC(cpu_num)};
  if (!set) throw std::bad_alloc{};
  CPU_ZERO_S(CPU_ALLOC_SIZE(cpu_num), set.get());
  return set;
}
#endif

/**
 * @return The IDs of logical CPUs allowed for the current process (empty on
 * platforms other than Linux).
 * @throw std::system_error if the CPUs cannot be retrieved.
 */
auto
GetAllowedCPUs()  //
    -> std::vector<size_t>
{
  std::vector<size_t> ids{};
#ifdef __linux__
  // enlarge a CPU set until it covers the CPU mask of the kernel
  for (auto cpu_num = kInitialCPUNum;; cpu_num *= 2) {
    const auto set = AllocateCPUSet(cpu_num);
    const auto size = CPU_ALLOC_SIZE(cpu_num);
    if (sched_getaffinity(0, size, set.get()) != 0) {
      if (errno == EINVAL && cpu_num < kCPUIDLimit) continue;
      throw std::system_error{errno, std::generic_category(), "sched_getaffinity failed"};
    }
    for (size_t id = 0; id < cpu_num; ++id) {
      if (CPU_ISSET_S(id, size, set.get())) {
        ids.emplace_back(id);
      }
    }
    break;
  }
#endif
  return ids;
}

/*############################################################################*
 * Local utilities for placement
 *############################################################################*/

/**
 * @param cpu A logical CPU.
 * @return A key for sorting logical CPUs in a compact manner.
 */
auto
CompactKey(              //
    const CPUInfo& cpu)  //
    -> std::tuple<size_t, bool, size_t, size_t, size_t, size_t, size_t>
{
  return {cpu.smt_rank, cpu.is_efficient, cpu.node, cpu.llc, cpu.package, cpu.core, cpu.id};
}

/**
 * @param tier Logical CPUs with the same SMT rank and core type in a compact
 * order.
 * @return The IDs of the CPUs in a scatter order.
 */
auto
ScatterTier(                              //
    const std::span<const CPUInfo> tier)  //
    -> std::vector<size_t>
{
  // collect LLC groups for each NUMA node in a compact order
  std::map<size_t, std::vector<std::vector<size_t>>> nodes{};
  for (size_t i = 0; i < tier.size(); ++i) {
    auto& groups = nodes[tier[i].node];
    if (i == 0 || tier[i].llc != tier[i - 1].llc || tier[i].node != tier[i - 1].node) {
      groups.emplace_back();
    }
    groups.back().emplace_back(tier[i].id);
  }

  // order LLC groups by alternating NUMA nodes
  std::vector<const std::vector<size_t>*> groups{};
  for (size_t i = 0; groups.size() < tier.size(); ++i) {
    auto added = false;
    for (const auto& [node, node_groups] : nodes) {
      if (i < node_groups.size()) {
        groups.emplace_back(&node_groups[i]);
        added = true;
      }
    }
    if (!added) break;
  }

  // take logical CPUs from LLC groups in a round-robin manner
  std::vector<size_t> ids{};
  ids.reserve(tier.size());
  for (size_t i = 0; ids.size() < tier.size(); ++i) {
    for (const auto* group : groups) {
      if (i < group->size()) {
        ids.emplace_back((*group)[i]);
      }
    }
  }
  return ids;
}

}  // namespace

/*############################################################################*
 * Global utilities
 *############################################################################*/

auto
ToString(                         //
    const AffinityPolicy policy)  //
    -> std::string_view
{
  switch (policy) {
    case AffinityPolicy::kCompact:
      return "compact";
    case AffinityPolicy::kScatter:
      return "scatter";
    case AffinityPolicy::kNone:
    default:
      return "none";
  }
}

auto
ParseAffinityPolicy(              //
    const std::string_view name)  //
    -> std::optional<AffinityPolicy>
{
  for (const auto policy :
       {AffinityPolicy::kNone, AffinityPolicy::kCompact, AffinityPolicy::kScatter}) {
    if (ToString(policy) == name) return policy;
  }
  return std::nullopt;
}

void
PinCurrentThread(  //
    [[maybe_unused]] const size_t cpu_id)
{
#ifdef __linux__
  if (cpu_id >= kCPUIDLimit) {
    throw std::system_error{EINVAL, std::generic_category(), "Too large CPU ID"};
  }

  // the kernel regards CPUs beyond a given set as unset, so allocate the least
  const auto set = AllocateCPUSet(cpu_id + 1);
  const auto size = CPU_ALLOC_SIZE(cpu_id + 1);
  CPU_SET_S(cpu_id, size, set.get());
  if (const auto rc = pthread_setaffinity_np(pthread_self(), size, set.get()); rc != 0) {
    throw std::system_error{rc, std::generic_category(), "pthread_setaffinity_np failed"};
  }
#endif
}

/*############################################################################*
 * Public builders
 *############################################################################*/

auto
CPUTopology::Load(  //
    const std::filesystem::path& sysfs_root,
    const std::optional<std::vector<size_t>>& allowed)  //
    -> CPUTopology
{
  auto ids = allowed.has_value() ? *allowed : GetAllowedCPUs();
  std::ranges::sort(ids);
  const auto [last, end] = std::ranges::unique(ids);
  ids.erase(last, end);

  const auto& cpu_dir = sysfs_root / "system" / "cpu";
  std::error_code ec{};
  if (ids.empty() || !std::filesystem::is_directory(cpu_dir, ec)) return {};

  const auto& nodes = ReadNodes(sysfs_root / "system" / "node");
  const auto& atom_ids = ReadCPUList(sysfs_root / "cpu_atom" / "cpus");
  const std::set<size_t> efficient{atom_ids.begin(), atom_ids.end()};

  std::vector<CPUInfo> cpus{};
  cpus.reserve(ids.size());
  std::vector<std::optional<size_t>> llcs{};
  llcs.reserve(ids.size());
  for (const auto id : ids) {
    const auto& dir = cpu_dir / ("cpu" + std::to_string(id));
    const auto node = nodes.find(id);
    cpus.push_back(CPUInfo{
        .id = id,
        .node = (node == nodes.end()) ? 0 : node->second,
        .package = ReadInt(dir / "topology" / "physical_package_id").value_or(0),
        .core = ReadInt(dir / "topology" / "core_id").value_or(id),
        .is_efficient = efficient.contains(id),
    });
    llcs.emplace_back(FindLLC(dir));
  }

  // use packages as LLC groups if cache information is unavailable
  std::map<size_t, size_t> package_heads{};
  for (const auto& cpu : cpus) {
    package_heads.try_emplace(cpu.package, cpu.id);  // CPUs are sorted by IDs
  }
  // rank logical CPUs in each physical core
  std::map<std::pair<size_t, size_t>, size_t> core_sizes{};
  for (size_t i = 0; i < cpus.size(); ++i) {
    auto& cpu = cpus[i];
    cpu.llc = llcs[i].value_or(package_heads[cpu.package]);
    cpu.smt_rank = core_sizes[{cpu.package, cpu.core}]++;
  }

  return CPUTopology{std::move(cpus)};
}

/*############################################################################*
 * Public APIs
 *############################################################################*/

auto
CPUTopology::GetPlacement(              //
    const AffinityPolicy policy) const  //
    -> std::vector<size_t>
{
  std::vector<size_t> ids{};
  if (policy == AffinityPolicy::kNone || cpus_.empty()) return ids;

  auto cpus = cpus_;
  std::ranges::sort(cpus, {}, CompactKey);
  ids.reserve(cpus.size());
  if (policy == AffinityPolicy::kCompact) {
    for (const auto& cpu : cpus) {
      ids.emplace_back(cpu.id);
    }
    return ids;
  }

  // scatter logical CPUs in each tier of SMT ranks and core types
  for (auto begin = cpus.cbegin(); begin != cpus.cend();) {
    const auto end = std::find_if(begin, cpus.cend(), [&](const CPUInfo& cpu) {
      return cpu.smt_rank != begin->smt_rank || cpu.is_efficient != begin->is_efficient;
    });
    const auto& tier_ids = ScatterTier(std::span{begin, end});
    ids.insert(ids.end(), tier_ids.begin(), tier_ids.end());
    begin = end;
  }
  return ids;
}

/*############################################################################*
 * Internal constructors
 *############################################################################*/

CPUTopology::CPUTopology(  //
    std::vector<CPUInfo> cpus)
    : cpus_{std::move(cpus)}
{
}

}  // namespace dbgroup::thread
