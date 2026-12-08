/*
 * Copyright 2021 Database Group, Nagoya University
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
#include "dbgroup/thread/epoch_manager.hpp"

// C++ standard libraries
#include <atomic>
#include <chrono>
#include <cstddef>
#include <latch>
#include <memory>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// local sources
#include "dbgroup/thread/epoch_guard.hpp"
#include "dbgroup/thread/id_manager.hpp"
#include "dbgroup/types.hpp"

namespace dbgroup::thread::test
{
/*############################################################################*
 * Global constants
 *############################################################################*/

constexpr size_t kEpochInterval = 1;
constexpr std::chrono::milliseconds kSleepTime{kEpochInterval};
constexpr size_t kLoopNum = 100;
constexpr size_t kThreadNum = 2;

/*############################################################################*
 * Fixture definitions
 *############################################################################*/

template <class Serial>
class EpochManagerFixture : public ::testing::Test
{
 protected:
  /*##########################################################################*
   * Test setup/teardown
   *##########################################################################*/

  void
  SetUp() override
  {
    epoch_manager_ = std::make_unique<EpochManager<Serial>>(kEpochInterval);
  }

  void
  TearDown() override
  {
  }

  void
  GlobalEpochWithoutGuardProgressOverTime()
  {
    auto prev = epoch_manager_->GetCurrentEpoch();
    for (size_t i = 0; i < kLoopNum; ++i) {
      Serial cur;
      while (true) {
        cur = epoch_manager_->GetCurrentEpoch();
        if (cur != prev) break;
        std::this_thread::sleep_for(kSleepTime);
      }
      EXPECT_GT(cur, prev);
      prev = cur;
    }
  }

  static void
  GlobalEpochWithCustomGetterFollowGeneratedEpochs()
  {
    // skip epochs to distinguish generated ones from the default ones
    constexpr auto kStep = static_cast<decltype(Serial::v)>(4);
    Serial gen{};  // used by the constructor and then only by the worker thread
    const EpochManager<Serial> manager{kEpochInterval, [&gen]() -> Serial { return gen += kStep; }};

    auto prev = manager.GetCurrentEpoch();
    EXPECT_EQ(prev.v % kStep, 0);
    for (size_t i = 0; i < kLoopNum; ++i) {
      Serial cur;
      while (true) {
        cur = manager.GetCurrentEpoch();
        if (cur != prev) break;
        std::this_thread::sleep_for(kSleepTime);
      }
      EXPECT_GT(cur, prev);
      EXPECT_EQ(cur.v % kStep, 0);
      prev = cur;
    }
  }

  void
  GlobalEpochWithGuardProgressOverTime()
  {
    [[maybe_unused]] const auto grd = epoch_manager_->CreateEpochGuard();
    auto prev = epoch_manager_->GetCurrentEpoch();
    for (size_t i = 0; i < kLoopNum; ++i) {
      Serial cur;
      while (true) {
        cur = epoch_manager_->GetCurrentEpoch();
        if (cur != prev) break;
        std::this_thread::sleep_for(kSleepTime);
      }
      EXPECT_GT(cur, prev);
      prev = cur;
    }
  }

  void
  MinEpochWithoutGuardProgressOverTime()
  {
    auto prev = epoch_manager_->GetMinEpoch();
    for (size_t i = 0; i < kLoopNum; ++i) {
      Serial cur;
      while (true) {
        cur = epoch_manager_->GetMinEpoch();
        if (cur != prev) break;
        std::this_thread::sleep_for(kSleepTime);
      }
      EXPECT_GT(cur, prev);
      prev = cur;
    }
  }

  void
  MinEpochWithGuardNotExceedProtectedEpoch()
  {
    [[maybe_unused]] const auto grd = epoch_manager_->CreateEpochGuard();
    // the guard has entered an epoch before the current one
    const auto protected_epoch = --epoch_manager_->GetCurrentEpoch();
    for (size_t i = 0; i < kLoopNum; ++i) {
      EXPECT_LE(epoch_manager_->GetMinEpoch(), protected_epoch);
      std::this_thread::sleep_for(kSleepTime);
    }
  }

  void
  MinEpochWithSelfMovedGuardNotExceedProtectedEpoch()
  {
    auto grd = epoch_manager_->CreateEpochGuard();
    auto& alias = grd;  // avoid warnings for self-move
    grd = std::move(alias);
    // the guard has entered an epoch before the current one
    const auto protected_epoch = --epoch_manager_->GetCurrentEpoch();
    for (size_t i = 0; i < kLoopNum; ++i) {
      EXPECT_LE(epoch_manager_->GetMinEpoch(), protected_epoch);
      std::this_thread::sleep_for(kSleepTime);
    }
  }

  void
  MinEpochWithMoveAssignedGuardProtectOnlyNewEpoch()
  {
    EpochManager<Serial> other{kEpochInterval};
    EpochGuard grd{};  // a default-constructed guard protects nothing
    grd = other.CreateEpochGuard();
    grd = epoch_manager_->CreateEpochGuard();  // leave the epoch of `other`
    // the guard has entered an epoch before the current one
    const auto protected_epoch = --epoch_manager_->GetCurrentEpoch();

    auto prev = other.GetMinEpoch();
    for (size_t i = 0; i < kLoopNum; ++i) {
      Serial cur;
      while (true) {
        cur = other.GetMinEpoch();
        if (cur != prev) break;
        std::this_thread::sleep_for(kSleepTime);
      }
      EXPECT_GT(cur, prev);
      EXPECT_LE(epoch_manager_->GetMinEpoch(), protected_epoch);
      prev = cur;
    }
  }

  static void
  CreateEpochGuardWithOverflowedIDThrowOutOfRange()
  {
    const auto max_num = IDManager::GetMaxThreadNum();
    IDManager::SetMaxThreadNum(1);
    EpochManager<Serial> manager{kEpochInterval};  // accept only the thread ID 0
    IDManager::SetMaxThreadNum(max_num);

    // hold IDs in multiple threads at once to ensure some of them are nonzero
    std::atomic_size_t throw_num{0};
    std::latch ready{kThreadNum};
    auto f = [&] {
      const auto id = IDManager::GetThreadID();
      ready.arrive_and_wait();
      if (id == 0) {
        EXPECT_NO_THROW(static_cast<void>(manager.CreateEpochGuard()));
      } else {
        EXPECT_THROW(static_cast<void>(manager.CreateEpochGuard()), std::out_of_range);
        throw_num.fetch_add(1, std::memory_order_relaxed);
      }
    };
    std::vector<std::thread> threads{};
    threads.reserve(kThreadNum);
    for (size_t i = 0; i < kThreadNum; ++i) {
      threads.emplace_back(f);
    }
    for (auto& t : threads) {
      t.join();
    }
    EXPECT_GE(throw_num.load(std::memory_order_relaxed), 1);
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  std::unique_ptr<EpochManager<Serial>> epoch_manager_{};
};

/*############################################################################*
 * Preparation for typed testing
 *############################################################################*/

using Types = ::testing::Types<Serial16_t, Serial32_t, Serial64_t>;
TYPED_TEST_SUITE(EpochManagerFixture, Types);

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TYPED_TEST(               //
    EpochManagerFixture,  //
    GlobalEpochWithoutGuardProgressOverTime)
{
  TestFixture::GlobalEpochWithoutGuardProgressOverTime();
}

TYPED_TEST(               //
    EpochManagerFixture,  //
    GlobalEpochWithCustomGetterFollowGeneratedEpochs)
{
  TestFixture::GlobalEpochWithCustomGetterFollowGeneratedEpochs();
}

TYPED_TEST(               //
    EpochManagerFixture,  //
    GlobalEpochWithGuardProgressOverTime)
{
  TestFixture::GlobalEpochWithGuardProgressOverTime();
}

TYPED_TEST(               //
    EpochManagerFixture,  //
    MinEpochWithoutGuardProgressOverTime)
{
  TestFixture::MinEpochWithoutGuardProgressOverTime();
}

TYPED_TEST(               //
    EpochManagerFixture,  //
    MinEpochWithGuardNotExceedProtectedEpoch)
{
  TestFixture::MinEpochWithGuardNotExceedProtectedEpoch();
}

TYPED_TEST(               //
    EpochManagerFixture,  //
    MinEpochWithSelfMovedGuardNotExceedProtectedEpoch)
{
  TestFixture::MinEpochWithSelfMovedGuardNotExceedProtectedEpoch();
}

TYPED_TEST(               //
    EpochManagerFixture,  //
    MinEpochWithMoveAssignedGuardProtectOnlyNewEpoch)
{
  TestFixture::MinEpochWithMoveAssignedGuardProtectOnlyNewEpoch();
}

TYPED_TEST(               //
    EpochManagerFixture,  //
    CreateEpochGuardWithOverflowedIDThrowOutOfRange)
{
  TestFixture::CreateEpochGuardWithOverflowedIDThrowOutOfRange();
}

}  // namespace dbgroup::thread::test
