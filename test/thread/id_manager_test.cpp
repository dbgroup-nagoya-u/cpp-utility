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
#include "dbgroup/thread/id_manager.hpp"

// C++ standard libraries
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// local sources
#include "dbgroup/constants.hpp"

namespace dbgroup::thread::test
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/*############################################################################*
 * Fixture declaration
 *############################################################################*/

class IDManagerFixture : public ::testing::Test
{
 protected:
  /*##########################################################################*
   * Constants
   *##########################################################################*/

  /*##########################################################################*
   * Setup/Teardown
   *##########################################################################*/

  void
  SetUp() override
  {
    IDManager::SetMaxThreadNum(kLogicalCoreNum);
  }

  void
  TearDown() override
  {
  }

  /*##########################################################################*
   * Utilities for verification
   *##########################################################################*/

  static void
  ReserveAllThreadIDs()
  {
    std::mutex mtx{};
    std::atomic_size_t cnt{0};
    std::array<bool, kLogicalCoreNum> reserved{};
    reserved.fill(false);
    std::vector<std::thread> threads{};
    threads.reserve(kLogicalCoreNum);

    auto f = [&] {
      const auto id = IDManager::GetThreadID();
      reserved.at(id) = true;
      cnt.fetch_add(1, std::memory_order_release);
      const std::lock_guard guard{mtx};
    };

    {
      const std::lock_guard guard{mtx};
      for (size_t i = 0; i < kLogicalCoreNum; ++i) {
        threads.emplace_back(f);
      }
      while (cnt.load(std::memory_order_acquire) < kLogicalCoreNum) {
        std::this_thread::sleep_for(std::chrono::microseconds{1});
      }
    }
    for (auto& t : threads) {
      t.join();
    }

    for (const auto flag : reserved) {
      EXPECT_TRUE(flag);
    }
  }
};

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST_F(IDManagerFixture, GetThreadIDReturnsUniqueIDs)
{  //
  ReserveAllThreadIDs();
}

TEST_F(IDManagerFixture, GetThreadIDReturnsTheSameIDInEachThread)
{
  std::thread{[] {
    const auto id = IDManager::GetThreadID();
    EXPECT_TRUE(IDManager::IsReserved(id));
    EXPECT_EQ(IDManager::GetThreadID(), id);
  }}.join();
}

TEST_F(IDManagerFixture, SetMaxThreadNumWithZeroThrowOutOfRange)
{
  EXPECT_THROW(IDManager::SetMaxThreadNum(0), std::out_of_range);
  EXPECT_EQ(IDManager::GetMaxThreadNum(), kLogicalCoreNum);  // keep the previous value
}

TEST_F(IDManagerFixture, SetMaxThreadNumOverCapacityThrowOutOfRange)
{
  EXPECT_THROW(IDManager::SetMaxThreadNum(kMaxThreadCapacity + 1), std::out_of_range);
  EXPECT_EQ(IDManager::GetMaxThreadNum(), kLogicalCoreNum);  // keep the previous value
}

TEST_F(IDManagerFixture, ExitedThreadsReleaseTheirIDs)
{  //
  ReserveAllThreadIDs();
  ReserveAllThreadIDs();
}

TEST_F(IDManagerFixture, GetThreadIDWithoutFreeIDsThrowRangeError)
{
  IDManager::SetMaxThreadNum(1);

  // reserve the only thread ID in another thread
  std::promise<void> reserved{};
  std::promise<void> released{};
  std::thread holder{[&reserved, f = released.get_future()] {
    static_cast<void>(IDManager::GetThreadID());
    reserved.set_value();
    f.wait();
  }};
  reserved.get_future().wait();

  std::thread{[] {
    EXPECT_THROW(static_cast<void>(IDManager::GetThreadID()), std::range_error);
  }}.join();

  released.set_value();
  holder.join();
  std::thread{[] {  // the failed thread does not affect later assignments
    EXPECT_EQ(IDManager::GetThreadID(), 0);
  }}
      .join();
}

TEST_F(IDManagerFixture, GetThreadIDAfterReleasingIDThrowLogicError)
{
  // a thread-local object whose destructor runs after the thread releases its ID
  struct CallAtExit {
    explicit CallAtExit(  //
        bool* const threw_flag)
        : threw{threw_flag}
    {
    }

    CallAtExit(const CallAtExit&) = delete;
    CallAtExit(CallAtExit&&) = delete;
    auto operator=(const CallAtExit&) -> CallAtExit& = delete;
    auto operator=(CallAtExit&&) -> CallAtExit& = delete;

    ~CallAtExit()
    {
      try {
        static_cast<void>(IDManager::GetThreadID());
      } catch (const std::logic_error&) {
        *threw = true;
      } catch (...) {  // NOLINT(bugprone-empty-catch): report no exceptions
      }
    }

    bool* threw{};
  };

  bool threw = false;
  size_t id{};
  std::thread{[&threw, &id] {
    thread_local const CallAtExit obj{&threw};  // constructed before assigning an ID
    id = IDManager::GetThreadID();
  }}.join();

  EXPECT_TRUE(threw);
  EXPECT_FALSE(IDManager::IsReserved(id));  // the ID is not reassigned
}

TEST_F(IDManagerFixture, IsReservedShowsProperBoolValues)
{
  std::mutex mtx{};
  std::atomic_size_t cnt{0};
  std::vector<std::thread> threads{};
  threads.reserve(kLogicalCoreNum);

  auto f = [&] {
    [[maybe_unused]] const auto id = IDManager::GetThreadID();
    cnt.fetch_add(1, std::memory_order_release);
    const std::lock_guard guard{mtx};
  };

  {
    const std::lock_guard guard{mtx};
    for (size_t i = 0; i < kLogicalCoreNum; ++i) {
      threads.emplace_back(f);
    }
    while (cnt.load(std::memory_order_acquire) < kLogicalCoreNum) {
      std::this_thread::sleep_for(std::chrono::microseconds{1});
    }
    for (size_t id = 0; id < kLogicalCoreNum; ++id) {
      EXPECT_TRUE(IDManager::IsReserved(id));
    }
  }
  for (auto& t : threads) {
    t.join();
  }

  for (size_t id = 0; id < kLogicalCoreNum; ++id) {
    EXPECT_FALSE(IDManager::IsReserved(id));
  }
  EXPECT_FALSE(IDManager::IsReserved(kMaxThreadCapacity));
}

// keep testing the deprecated API until its removal
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"
TEST_F(IDManagerFixture, ThreadHeartBeatsShowProperBoolValues)
{
  std::mutex mtx{};
  std::atomic_size_t cnt{0};
  std::array<std::weak_ptr<size_t>, kLogicalCoreNum> hbs{};
  std::vector<std::thread> threads{};
  threads.reserve(kLogicalCoreNum);

  auto f = [&] {
    const auto id = IDManager::GetThreadID();
    hbs.at(id) = IDManager::GetHeartBeat();
    cnt.fetch_add(1, std::memory_order_release);
    const std::lock_guard guard{mtx};
  };

  {
    const std::lock_guard guard{mtx};
    for (size_t i = 0; i < kLogicalCoreNum; ++i) {
      threads.emplace_back(f);
    }
    while (cnt.load(std::memory_order_acquire) < kLogicalCoreNum) {
      std::this_thread::sleep_for(std::chrono::microseconds{1});
    }
    for (const auto& flag : hbs) {
      EXPECT_FALSE(flag.expired());
    }
  }
  for (auto& t : threads) {
    t.join();
  }

  for (const auto& flag : hbs) {
    EXPECT_TRUE(flag.expired());
  }
}
#pragma GCC diagnostic pop

}  // namespace dbgroup::thread::test
