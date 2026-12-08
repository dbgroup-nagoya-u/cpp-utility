/*
 * Copyright 2024 Database Group, Nagoya University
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

#ifndef CPP_UTILITY_DBGROUP_LOCK_OPTIQL_HPP_
#define CPP_UTILITY_DBGROUP_LOCK_OPTIQL_HPP_

// C++ standard libraries
#include <atomic>
#include <cstdint>
#include <type_traits>
#include <utility>

// local sources
#include "dbgroup/constants.hpp"
#include "dbgroup/lock/component/unique_guard.hpp"
#include "dbgroup/lock/utility.hpp"

namespace dbgroup::lock
{
/**
 * @brief An optimistic queuing lock (OptiQL).
 *
 * The 64-bit lock word consists of the following fields:
 *
 * | Bits   | Field   | Description                                    |
 * |--------|---------|------------------------------------------------|
 * | 63     | X       | A flag for exclusive locks held or requested.  |
 * | 62     | OP      | An opportunistic read flag.                    |
 * | 61..32 | Tail    | The ID of the tail queue node.                 |
 * | 31..0  | Version | A version value for optimistic reads.          |
 */
class OptiQL
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using XMode = component::XMode;
  using XGuardBase = component::UniqueGuard<OptiQL, XMode, component::QIDXVersions>;

 public:
  /*##########################################################################*
   * Public type declarations
   *##########################################################################*/

  /**
   * @brief A scoped guard for exclusive locks.
   *
   */
  class XGuard;

  /**
   * @brief A guard for optimistic reads with version-based verification.
   *
   */
  class OptGuard;

  /*##########################################################################*
   * Public constants
   *##########################################################################*/

  /// @brief The maximum number of queue nodes.
  static constexpr uint64_t kQNodeNum = 1UL << 16UL;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  constexpr OptiQL() noexcept = default;

  OptiQL(const OptiQL&) = delete;
  OptiQL(OptiQL&&) = delete;

  auto operator=(const OptiQL&) -> OptiQL& = delete;
  auto operator=(OptiQL&&) -> OptiQL& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~OptiQL() = default;

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @return An empty guard instance with the current version value.
   *
   * @note This function does not give up reading a version value and continues
   * with busy waiting.
   */
  [[nodiscard]]
  auto
  GetVersion() noexcept  //
      -> OptGuard
  {
    uint64_t cur{};
    while (true) {
      cur = LockWord().load(kAcquire);
      if ((cur & kXAndOPReadMask) != kXLock) [[likely]] {
        break;  // released or opportunistically readable
      }
      CPP_UTILITY_SPINLOCK_HINT
    }

    return OptGuard{this, static_cast<uint32_t>(cur & kVersionMask)};
  }

  /**
   * @brief Get an exclusive lock.
   *
   * @return A guard instance for the acquired lock.
   * @note This function does not give up acquiring a lock and continues with
   * spinlock and back-off.
   */
  [[nodiscard]]
  auto
  LockX() noexcept  //
      -> XGuard
  {
    uint32_t ver{};
    return AcquireX(ver, kSkipVerify);
  }

  /*##########################################################################*
   * Public type definitions
   *##########################################################################*/

  class XGuard : public XGuardBase
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    constexpr XGuard() noexcept = default;

    /**
     * @param dest The address of a target lock.
     * @param qid A queue node ID to be held.
     * @param ver The current version.
     */
    constexpr explicit XGuard(  //
        OptiQL* const dest,
        const uint64_t qid,
        const uint32_t ver) noexcept
        : XGuardBase{dest, qid, ver, ver + 1U}
    {
    }

    /*########################################################################*
     * Public APIs
     *########################################################################*/

    /**
     * @return The version when this guard was created.
     */
    [[nodiscard]]
    constexpr auto
    GetVersion() const noexcept  //
        -> uint32_t
    {
      return ctx_.old_ver;
    }

    /**
     * @brief Set a desired version after unlocking.
     *
     * @param ver A desired version after unlocking.
     */
    constexpr void
    SetVersion(  //
        const uint32_t ver) noexcept
    {
      ctx_.new_ver = ver;
    }

    /**
     * @brief Reset the version after unlocking to the version when this lock
     * was acquired (i.e., the result of `GetVersion()`).
     *
     * Unlocking increments the version by default, so this function is useful
     * when a writer gives up modifying the protected data (e.g., if it fails
     * to acquire another lock), not to fail concurrent optimistic readers.
     *
     * @note The caller must guarantee that no data protected by this lock has
     * been modified.
     */
    constexpr void
    ResetVersion() noexcept
    {
      ctx_.new_ver = ctx_.old_ver;
    }
  };

  class OptGuard
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    constexpr OptGuard() noexcept = default;

    /**
     * @param dest The address of a target lock.
     * @param ver The current version.
     */
    constexpr OptGuard(  //
        OptiQL* const dest,
        const uint32_t ver) noexcept
        : dest_{dest}
        , ver_{ver}
    {
    }

    constexpr OptGuard(const OptGuard&) noexcept = default;
    constexpr OptGuard(OptGuard&&) noexcept = default;

    constexpr auto operator=(const OptGuard&) noexcept -> OptGuard& = default;
    constexpr auto operator=(OptGuard&&) noexcept -> OptGuard& = default;

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    ~OptGuard() = default;

    /*########################################################################*
     * Public getters
     *########################################################################*/

    /**
     * @retval true if this instance has a valid version.
     * @retval false otherwise.
     */
    constexpr explicit
    operator bool() const noexcept
    {
      return dest_;
    }

    /**
     * @return The version when this guard was created.
     */
    [[nodiscard]]
    constexpr auto
    GetVersion() const noexcept  //
        -> uint32_t
    {
      return ver_;
    }

    /*########################################################################*
     * Public APIs
     *########################################################################*/

    /**
     * @param mask A bitmask for representing bits to be verified.
     * @retval true if a target version does not change from an expected one.
     * @retval false otherwise.
     */
    [[nodiscard]]
    auto
    VerifyVersion(                               //
        const uint32_t mask = kNoMask) noexcept  //
        -> bool
    {
      uint64_t cur{};
      while (true) {
        std::atomic_thread_fence(kAcquire);
        cur = dest_->LockWord().load(kAcquire);
        if ((cur & kXAndOPReadMask) != kXLock) [[likely]] {
          break;  // released or opportunistically readable
        }
        CPP_UTILITY_SPINLOCK_HINT
      }

      const auto expected = ver_;
      ver_ = static_cast<uint32_t>(cur & kVersionMask);
      return ((ver_ ^ expected) & mask) == 0;
    }

    /**
     * @brief Get an X lock if a given version is the same as the current one.
     *
     * @param mask A bitmask for representing bits to be verified.
     * @retval A guard instance if the lock is acquired.
     * @retval An empty guard instance otherwise.
     * @note This function verifies the version while entering the queue and
     * after acquiring the lock. If the version has been changed after
     * acquiring the lock, this function releases it without modifying the
     * version.
     */
    [[nodiscard]]
    auto
    TryLockX(                                    //
        const uint32_t mask = kNoMask) noexcept  //
        -> XGuard
    {
      std::atomic_thread_fence(kAcquire);
      auto guard = dest_->AcquireX(ver_, mask);
      if (guard) {
        dest_ = nullptr;
      }
      return guard;
    }

   private:
    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief The address of a target lock.
    OptiQL* dest_{};

    /// @brief A version when creating this guard.
    uint32_t ver_{};
  };

 private:
  /*##########################################################################*
   * Friend classes
   *##########################################################################*/

  template <class, class, class>
  friend class component::UniqueGuard;

  /*##########################################################################*
   * Internal APIs
   *##########################################################################*/

  /**
   * @return An atomic reference to the lock state.
   * @note All the accesses to the lock state must be done via this function.
   */
  [[nodiscard]]
  auto
  LockWord() const noexcept  //
      -> std::atomic_ref<uint64_t>
  {
    return std::atomic_ref{lock_};
  }

  /**
   * @brief Release a lock held by a guard.
   *
   * @tparam Mode A tag for representing the mode of a held lock.
   * @tparam Context A class of additional states for unlocking.
   * @param ctx Additional states held by the guard.
   */
  template <class Mode, class Context>
  void
  Unlock(  //
      [[maybe_unused]] const Context& ctx) noexcept
  {
    static_assert(std::is_same_v<Mode, XMode>);
    UnlockX(ctx.qid, ctx.old_ver, ctx.new_ver);
  }

  /**
   * @brief Get an X lock if a given version is the same as the current one.
   *
   * @param[in,out] ver An expected version. If acquiring the lock fails, this
   * is updated to the current version.
   * @param mask A bitmask for representing bits to be verified (zero for
   * skipping verification, i.e., this function never fails).
   * @retval A guard instance if the lock is acquired.
   * @retval An empty guard instance otherwise.
   */
  [[nodiscard]]
  auto AcquireX(  //
      uint32_t& ver,
      uint32_t mask) noexcept  //
      -> XGuard;

  /**
   * @brief Release an exclusive lock.
   *
   * @param qid The ID of the queue node corresponding to this lock.
   * @param old_ver A version when acquiring this lock.
   * @param new_ver A desired version after unlocking.
   * @note If a thread calls this function without acquiring an X lock, it will
   * corrupt an internal lock state.
   */
  void UnlockX(  //
      uint64_t qid,
      uint64_t old_ver,
      uint64_t new_ver) noexcept;

  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief A lock state representing no locks.
  static constexpr uint64_t kNoLocks = 0b000;

  /// @brief A lock state representing an exclusive lock.
  static constexpr uint64_t kXLock = 1UL << 63UL;

  /// @brief A lock state representing an opportunistic lock.
  static constexpr uint64_t kOPReadFlag = 1UL << 62UL;

  /// @brief A bit mask for extracting an X-lock state and opportunistic read flag.
  static constexpr uint64_t kXAndOPReadMask = kXLock | kOPReadFlag;

  /// @brief A bit mask for extracting a version value.
  static constexpr uint64_t kVersionMask = ~(~0UL << 32UL);

  /// @brief A bit mask for extracting a node pointer.
  static constexpr uint64_t kQIDMask = (kOPReadFlag - 1UL) ^ kVersionMask;

  /// @brief A bit shift for QNode.
  static constexpr uint64_t kQIDShift = 32UL;

  /// @brief A bit mask for extracting a lock state.
  static constexpr uint64_t kLockMask = ~(kVersionMask | kQIDMask);

  /// @brief A bitmask for skipping version verification.
  static constexpr uint32_t kSkipVerify = 0U;

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  static_assert(std::atomic_ref<uint64_t>::is_always_lock_free);

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The current lock state (accessed only via `LockWord`).
  alignas(std::atomic_ref<uint64_t>::required_alignment) mutable uint64_t lock_;
};

/*############################################################################*
 * Static assertions
 *############################################################################*/

static_assert(Lockable<OptiQL>);
static_assert(OptimisticallyLockable<OptiQL>);
static_assert(std::is_trivially_default_constructible_v<OptiQL>);
static_assert(std::is_trivially_destructible_v<OptiQL>);

}  // namespace dbgroup::lock

#endif  // CPP_UTILITY_DBGROUP_LOCK_OPTIQL_HPP_
