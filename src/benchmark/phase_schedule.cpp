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
#include <chrono>
#include <cstdint>
#include <stdexcept>
#include <vector>

// local sources
#include "dbgroup/constants.hpp"

namespace dbgroup::benchmark
{
/*############################################################################*
 * class PhaseSchedule
 *############################################################################*/

PhaseSchedule::PhaseSchedule(  //
    const std::vector<std::chrono::nanoseconds>& durations)
{
  if (durations.empty()) [[unlikely]] {
    throw std::runtime_error{"At least one phase is required."};
  }

  ends_.reserve(durations.size());
  std::chrono::nanoseconds end{0};
  for (const auto duration : durations) {
    if (duration <= std::chrono::nanoseconds::zero()) [[unlikely]] {
      throw std::runtime_error{"The duration of each phase must be positive."};
    }
    end += duration;
    ends_.emplace_back(end);
  }
}

auto
PhaseSchedule::GetStartTime(                 //
    const Clock_t::time_point now) noexcept  //
    -> Clock_t::time_point
{
  auto start = start_.load(kRelaxed);
  if (start == kUnset) {
    // only the first thread sets the start time
    const auto now_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(now.time_since_epoch());
    if (start_.compare_exchange_strong(start, now_ns.count(), kRelaxed, kRelaxed)) {
      start = now_ns.count();
    }
  }
  return Clock_t::time_point{
      std::chrono::duration_cast<Clock_t::duration>(std::chrono::nanoseconds{start})};
}

/*############################################################################*
 * class PhaseTracker
 *############################################################################*/

PhaseTracker::PhaseTracker(  //
    PhaseSchedule& schedule,
    const uint64_t check_interval)
    : schedule_{&schedule}
    , check_interval_{check_interval}
    , phase_num_{schedule.GetPhaseNum()}
{
  if (check_interval == 0) [[unlikely]] {
    throw std::runtime_error{"The check interval must be positive."};
  }
}

void
PhaseTracker::Update()
{
  remaining_ = check_interval_;

  const auto now = Clock_t::now();
  if (!started_) [[unlikely]] {
    start_ = schedule_->GetStartTime(now);
    started_ = true;
  }
  elapsed_ = std::chrono::duration_cast<std::chrono::nanoseconds>(now - start_);
  while (phase_ < phase_num_ && elapsed_ >= schedule_->GetEndTime(phase_)) {
    ++phase_;
  }
}

}  // namespace dbgroup::benchmark
