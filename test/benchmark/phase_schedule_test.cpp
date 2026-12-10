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
#include "dbgroup/benchmark/phase_schedule.hpp"

// C++ standard libraries
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// local sources
#include "common.hpp"

namespace dbgroup::benchmark::test
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The duration of each phase for testing.
constexpr std::chrono::milliseconds kPhaseDuration{20};

/// @brief The number of phases for testing.
constexpr size_t kPhaseNum = 3;

/// @brief The number of threads for multi-thread tests.
constexpr size_t kTestThreadNum = (kThreadNum > 4) ? kThreadNum : 4;

/// @brief A long duration that never finishes during tests.
constexpr std::chrono::hours kLongDuration{1};

/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @return The durations of phases for testing.
 */
auto
GetDurations()  //
    -> std::vector<std::chrono::nanoseconds>
{
  return std::vector<std::chrono::nanoseconds>(kPhaseNum, kPhaseDuration);
}

/**
 * @brief Check the current phase is consistent with the elapsed time.
 *
 * @return The number of inconsistencies.
 */
auto
CountInconsistencies(  //
    const PhaseSchedule& schedule,
    const size_t phase,
    const std::chrono::nanoseconds elapsed)  //
    -> size_t
{
  size_t errors = 0;
  if (phase > 0) {
    errors += elapsed < schedule.GetEndTime(phase - 1);  // never switch early
  }
  if (phase < schedule.GetPhaseNum()) {
    errors += elapsed >= schedule.GetEndTime(phase);  // never stay late
  }
  return errors;
}

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST(PhaseScheduleTest, InvalidArgumentsThrowExceptions)
{
  EXPECT_THROW(PhaseSchedule{{}}, std::runtime_error);
  EXPECT_THROW((PhaseSchedule{{kPhaseDuration, std::chrono::nanoseconds{0}}}), std::runtime_error);
  EXPECT_THROW((PhaseSchedule{{std::chrono::nanoseconds{-1}}}), std::runtime_error);

  PhaseSchedule schedule{GetDurations()};
  EXPECT_THROW((PhaseTracker{schedule, 0}), std::runtime_error);
}

TEST(PhaseScheduleTest, EndTimesAreAccumulated)
{
  const PhaseSchedule schedule{GetDurations()};
  ASSERT_EQ(schedule.GetPhaseNum(), kPhaseNum);
  for (size_t i = 0; i < kPhaseNum; ++i) {
    EXPECT_EQ(schedule.GetEndTime(i), kPhaseDuration * (i + 1));
  }
  EXPECT_THROW(std::ignore = schedule.GetEndTime(kPhaseNum), std::out_of_range);
}

TEST(PhaseScheduleTest, PhasesAdvanceInOrderUntilFinished)
{
  PhaseSchedule schedule{GetDurations()};
  PhaseTracker tracker{schedule, 1};
  size_t prev = tracker.GetPhase();
  EXPECT_EQ(prev, 0);

  size_t errors = 0;
  while (!tracker.IsFinished()) {
    const auto phase = tracker.GetPhase();
    errors += phase < prev;  // phases never go back
    errors += CountInconsistencies(schedule, phase, tracker.GetElapsedTime());
    prev = phase;
    std::this_thread::sleep_for(std::chrono::milliseconds{1});
  }
  EXPECT_EQ(errors, 0);
  EXPECT_EQ(tracker.GetPhase(), kPhaseNum);
  EXPECT_GE(tracker.GetElapsedTime(), kPhaseDuration * kPhaseNum);
}

TEST(PhaseScheduleTest, TrackersShareStartTime)
{
  constexpr std::chrono::milliseconds kDelay{10};
  PhaseSchedule schedule{{kLongDuration}};
  PhaseTracker first{schedule, 1};
  std::ignore = first.GetPhase();  // start the schedule

  std::this_thread::sleep_for(kDelay);
  PhaseTracker second{schedule, 1};
  std::ignore = second.GetPhase();
  EXPECT_GE(second.GetElapsedTime(), kDelay);
}

TEST(PhaseScheduleTest, ClockIsReadOncePerCheckInterval)
{
  constexpr uint64_t kInterval = 1'000;
  PhaseSchedule schedule{{kPhaseDuration, kLongDuration}};
  PhaseTracker tracker{schedule, kInterval};
  EXPECT_EQ(tracker.GetPhase(), 0);  // the first call reads the clock

  // the cached phase is returned until the next clock reading
  std::this_thread::sleep_for(kPhaseDuration * 2);
  for (uint64_t i = 1; i < kInterval; ++i) {
    ASSERT_EQ(tracker.GetPhase(), 0);
  }
  EXPECT_EQ(tracker.GetPhase(), 1);

  // the clock can be read explicitly
  PhaseTracker other{schedule, kInterval};
  other.Update();
  EXPECT_EQ(other.GetPhase(), 1);
}

TEST(PhaseScheduleTest, ConcurrentTrackersFinishConsistently)
{
  PhaseSchedule schedule{GetDurations()};
  std::atomic_size_t errors{0};
  auto worker = [&] {
    PhaseTracker tracker{schedule, 1};
    size_t prev = 0;
    while (!tracker.IsFinished()) {
      const auto phase = tracker.GetPhase();
      errors += phase < prev;
      errors += CountInconsistencies(schedule, phase, tracker.GetElapsedTime());
      prev = phase;
    }
  };

  std::vector<std::thread> threads{};
  for (size_t i = 0; i < kTestThreadNum; ++i) {
    threads.emplace_back(worker);
  }
  for (auto& t : threads) {
    t.join();
  }
  EXPECT_EQ(errors.load(), 0);
}

}  // namespace dbgroup::benchmark::test
