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

#ifndef CPP_UTILITY_DBGROUP_BENCHMARK_PHASE_SCHEDULE_HPP_
#define CPP_UTILITY_DBGROUP_BENCHMARK_PHASE_SCHEDULE_HPP_

// C++ standard libraries
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <vector>

namespace dbgroup::benchmark
{
/**
 * @brief A class for sharing the phases of a workload among threads.
 *
 * This class holds the durations of phases and their start time, which is set
 * when any thread checks the time first (e.g., when a benchmark starts). Thus,
 * all threads switch phases at the same time. Each thread checks its current
 * phase by using `PhaseTracker`.
 */
class PhaseSchedule
{
 public:
  /*##########################################################################*
   * Public type aliases
   *##########################################################################*/

  /// @brief A clock for measuring elapsed time.
  using Clock_t = ::std::chrono::steady_clock;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct a new schedule.
   *
   * @param durations The durations of phases.
   * @throw std::runtime_error if `durations` is empty or contains non-positive
   * durations.
   */
  explicit PhaseSchedule(  //
      const std::vector<std::chrono::nanoseconds>& durations);

  PhaseSchedule(const PhaseSchedule&) = delete;
  PhaseSchedule(PhaseSchedule&&) = delete;

  auto operator=(const PhaseSchedule& obj) -> PhaseSchedule& = delete;
  auto operator=(PhaseSchedule&&) -> PhaseSchedule& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~PhaseSchedule() = default;

  /*##########################################################################*
   * Public getters
   *##########################################################################*/

  /**
   * @return The number of phases.
   */
  [[nodiscard]]
  auto
  GetPhaseNum() const noexcept  //
      -> size_t
  {
    return ends_.size();
  }

  /**
   * @param phase A phase in [0, the number of phases).
   * @return The end time of the phase relative to the start time.
   */
  [[nodiscard]]
  auto
  GetEndTime(                    //
      const size_t phase) const  //
      -> std::chrono::nanoseconds
  {
    return ends_.at(phase);
  }

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @brief Get the start time of this schedule.
   *
   * If the start time has not been set, this function sets it to a given time.
   *
   * @param now The current time.
   * @return The start time.
   */
  auto GetStartTime(                     //
      Clock_t::time_point now) noexcept  //
      -> Clock_t::time_point;

 private:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief A sentinel value for indicating the start time is not set.
  static constexpr int64_t kUnset = std::numeric_limits<int64_t>::min();

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  // Assume the use of lock-free atomics.
  static_assert(std::atomic<int64_t>::is_always_lock_free);

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The end time of each phase relative to the start time.
  std::vector<std::chrono::nanoseconds> ends_{};

  /// @brief The start time in nanoseconds since the clock's epoch.
  std::atomic<int64_t> start_{kUnset};
};

/**
 * @brief A class for checking the current phase in each thread.
 *
 * This class reads the clock once per a given number of calls and caches the
 * current phase and elapsed time, so it rarely accesses shared cache lines and
 * the clock. Each thread should have its own tracker.
 *
 * @note A tracker refers to a given schedule, so the schedule must outlive the
 * tracker.
 */
class PhaseTracker
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Clock_t = PhaseSchedule::Clock_t;

 public:
  /*##########################################################################*
   * Public constants
   *##########################################################################*/

  /// @brief The default number of calls for reading the clock once.
  static constexpr uint64_t kDefaultCheckInterval = 64;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct a new tracker.
   *
   * @param schedule A schedule shared among threads.
   * @param check_interval The number of calls for reading the clock once.
   * @throw std::runtime_error if `check_interval` is zero.
   */
  explicit PhaseTracker(  //
      PhaseSchedule& schedule,
      uint64_t check_interval = kDefaultCheckInterval);

  PhaseTracker(const PhaseTracker&) = default;
  PhaseTracker(PhaseTracker&&) noexcept = default;

  auto operator=(const PhaseTracker& obj) -> PhaseTracker& = default;
  auto operator=(PhaseTracker&&) noexcept -> PhaseTracker& = default;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~PhaseTracker() = default;

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @brief Get the current phase.
   *
   * The first call starts the schedule if no other tracker has started it.
   *
   * @retval A phase in [0, the number of phases) if the schedule is running.
   * @retval The number of phases if all the phases have finished.
   */
  [[nodiscard]]
  auto
  GetPhase()  //
      -> size_t
  {
    if (--remaining_ == 0) [[unlikely]] {
      Update();
    }
    return phase_;
  }

  /**
   * @retval true if all the phases have finished.
   * @retval false otherwise.
   */
  [[nodiscard]]
  auto
  IsFinished()  //
      -> bool
  {
    return GetPhase() >= phase_num_;
  }

  /**
   * @return The elapsed time from the start as of the last clock reading.
   * @note This is useful for workloads changing continuously (e.g., moving a
   * hot spot gradually).
   */
  [[nodiscard]]
  auto
  GetElapsedTime() const noexcept  //
      -> std::chrono::nanoseconds
  {
    return elapsed_;
  }

  /**
   * @brief Read the clock and update the current phase immediately.
   */
  void Update();

 private:
  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief A schedule shared among threads.
  PhaseSchedule* schedule_{nullptr};

  /// @brief The number of calls for reading the clock once.
  uint64_t check_interval_{kDefaultCheckInterval};

  /// @brief The number of remaining calls until reading the clock.
  uint64_t remaining_{1};

  /// @brief The number of phases.
  size_t phase_num_{0};

  /// @brief The current phase.
  size_t phase_{0};

  /// @brief A flag for indicating the start time has been fetched.
  bool started_{false};

  /// @brief The start time of the schedule.
  Clock_t::time_point start_{};

  /// @brief The elapsed time from the start as of the last clock reading.
  std::chrono::nanoseconds elapsed_{0};
};

}  // namespace dbgroup::benchmark

#endif  // CPP_UTILITY_DBGROUP_BENCHMARK_PHASE_SCHEDULE_HPP_
