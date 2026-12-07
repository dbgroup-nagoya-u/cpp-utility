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

// the corresponding header
#include "dbgroup/lock/mcs_lock.hpp"

// C++ standard libraries
#include <atomic>
#include <cassert>
#include <cstdint>
#include <utility>

// local sources
#include "dbgroup/constants.hpp"
#include "dbgroup/lock/utility.hpp"

namespace dbgroup::lock
{
namespace
{
/*############################################################################*
 * Local constants
 *############################################################################*/

/// @brief A tag for indicating no queue node is cached after registration.
constexpr uintptr_t kEmptyTag = 1;

/// @brief A tag for indicating the deleter of the current thread has run.
constexpr uintptr_t kReleasedTag = 2;

/*############################################################################*
 * Static variables
 *############################################################################*/

/**
 * @brief A thread local queue node cache.
 *
 * This variable is trivially destructible so that accessing it does not
 * require guard checks. Its value is one of the following:
 * - `nullptr`: no deleter has been registered (the initial state),
 * - `kEmptyTag`: no queue node is cached,
 * - `kReleasedTag`: the deleter has run at thread exit, or
 * - otherwise: the cached queue node.
 */
thread_local MCSLock* _tls{};  // NOLINT

/*############################################################################*
 * Local classes
 *############################################################################*/

/**
 * @brief A class for deleting the cached queue node at thread exit.
 *
 */
class QNodeDeleter
{
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  constexpr QNodeDeleter() noexcept = default;

  // forbid any copying/moving
  QNodeDeleter(const QNodeDeleter&) = delete;
  QNodeDeleter(QNodeDeleter&&) = delete;
  auto operator=(const QNodeDeleter&) -> QNodeDeleter& = delete;
  auto operator=(QNodeDeleter&&) -> QNodeDeleter& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  /**
   * @brief Invalidate the cache and delete the cached queue node.
   *
   * After this destructor, lock operations in later thread-local destructors
   * allocate and delete queue nodes directly.
   */
  ~QNodeDeleter()
  {
    if (reinterpret_cast<uintptr_t>(_tls) > kReleasedTag) {
      delete _tls;
    }
    _tls = reinterpret_cast<MCSLock*>(kReleasedTag);
  }
};

/*############################################################################*
 * Local utilities
 *############################################################################*/

/**
 * @return A cached queue node if exist or a new one otherwise.
 */
auto
PopQNode()  //
    -> MCSLock*
{
  auto* const qnode = _tls;
  if (reinterpret_cast<uintptr_t>(qnode) > kReleasedTag) {
    _tls = reinterpret_cast<MCSLock*>(kEmptyTag);
    return qnode;
  }
  return new MCSLock{};
}

/**
 * @brief Cache or delete a queue node when the cache is not empty.
 *
 * When this thread caches a queue node for the first time, this function
 * registers a deleter. Note that a thread may cache queue nodes allocated by
 * other threads (e.g., when shared lock holders take over a queue node).
 *
 * @param qnode A queue node to be cached or deleted.
 */
[[gnu::noinline]]
void
PushQNodeSlow(  //
    MCSLock* const qnode) noexcept
{
  const auto cur = reinterpret_cast<uintptr_t>(_tls);
  if (cur == 0) {
    thread_local const QNodeDeleter deleter{};
    _tls = qnode;
  } else if (cur == kReleasedTag) {
    delete qnode;  // this thread is exiting
  } else {
    delete _tls;  // replace the cached node as `std::unique_ptr::reset` did
    _tls = qnode;
  }
}

/**
 * @brief Cache a queue node for reusing in the future.
 *
 * @param qnode A queue node to be cached.
 */
void
PushQNode(  //
    MCSLock* const qnode) noexcept
{
  if (reinterpret_cast<uintptr_t>(_tls) == kEmptyTag) {
    _tls = qnode;
  } else {
    PushQNodeSlow(qnode);
  }
}

}  // namespace

/*############################################################################*
 * Public APIs
 *############################################################################*/

auto
MCSLock::LockS()  //
    -> SGuard
{
  auto* qnode = PopQNode();
  qnode->LockWord().store(kNull, kRelaxed);
  auto ptr = reinterpret_cast<uint64_t>(qnode) | kSLock;

  auto cur = LockWord().load(kRelaxed);
  while (true) {
    if (cur) {  // there is the predecessor
      if (LockWord().compare_exchange_weak(cur, cur + kSLock, kAcquire, kRelaxed)) break;
    } else if (LockWord().compare_exchange_weak(cur, ptr, kAcqRel, kRelaxed)) {
      goto end;  // the initial shared lock
    }
    CPP_UTILITY_SPINLOCK_HINT
  }

  PushQNode(qnode);
  ptr = cur & kPtrMask;
  qnode = reinterpret_cast<MCSLock*>(ptr);
  if (cur & kIXLock) {  // wait for the predecessor to release the lock
    SpinWithYield(
        [](std::atomic_ref<uint64_t> lock, uint64_t* cur, const uint64_t ptr) noexcept -> bool {
          if ((*cur & kPtrMask) != ptr || (*cur & kIXLock) == 0) return true;
          *cur = lock.load(kAcquire);
          return false;
        },
        LockWord(), &cur, ptr);
    if ((cur & kPtrMask) != ptr) {
      while (true) {  // wait for the successor to fill its pointer
        ptr = qnode->LockWord().load(kAcquire) & kPtrMask;
        if (ptr) break;
        CPP_UTILITY_SPINLOCK_HINT
      }
      SpinWithYield(
          [](std::atomic_ref<uint64_t> next) noexcept -> bool {
            return (next.load(kAcquire) & kIXLock) == 0;
          },
          reinterpret_cast<MCSLock*>(ptr)->LockWord());
    }
  }
end:
  return SGuard{this, qnode};
}

auto
MCSLock::LockSIX()  //
    -> SIXGuard
{
  auto* const qnode = PopQNode();
  const auto new_tail = reinterpret_cast<uint64_t>(qnode) | kIXLock;

  auto cur = LockWord().load(kRelaxed);
  while (true) {
    qnode->LockWord().store((cur & kLockMask) | kOwned, kRelaxed);
    if (LockWord().compare_exchange_weak(cur, new_tail, kAcqRel, kRelaxed)) break;
    CPP_UTILITY_SPINLOCK_HINT
  }

  auto* const tail = reinterpret_cast<MCSLock*>(cur & kPtrMask);
  if (tail) {  // wait for the predecessor to release the lock
    tail->LockWord().fetch_add(new_tail & kPtrMask, kRelease);
    SpinWithYield(
        [](std::atomic_ref<uint64_t> qnode) noexcept -> bool {
          return (qnode.load(kAcquire) & kIXLock) == 0;
        },
        qnode->LockWord());
  }
  return SIXGuard{this, qnode};
}

/*############################################################################*
 * Internal APIs
 *############################################################################*/

void
MCSLock::UnlockS(  //
    MCSLock* const qnode) noexcept
{
  const auto this_ptr = reinterpret_cast<uint64_t>(qnode);
  auto next_ptr = qnode->LockWord().load(kAcquire) & kPtrMask;
  if (next_ptr == kNull) {  // this is the tail node
    auto cur = LockWord().load(kRelaxed);
    while ((cur & kPtrMask) == this_ptr) {
      const auto unlock = cur - kSLock;
      if (unlock & kLockMask) {
        if (LockWord().compare_exchange_weak(cur, unlock, kRelease, kRelaxed)) return;
      } else if (LockWord().compare_exchange_weak(cur, kNull, kAcqRel, kRelaxed)) {
        PushQNode(qnode);
        return;
      }
      CPP_UTILITY_SPINLOCK_HINT
    }

    while (true) {  // wait for the successor to fill its pointer
      next_ptr = qnode->LockWord().load(kAcquire) & kPtrMask;
      if (next_ptr) break;
      CPP_UTILITY_SPINLOCK_HINT
    }
  }

  auto* const next = reinterpret_cast<MCSLock*>(next_ptr);
  const auto old = next->LockWord().fetch_sub(kSLock, kAcqRel);
  if ((old & kLockMask) == kSLock) {
    PushQNode(qnode);
  }
  if ((old & (kOwned | kLockMask)) == kSLock) {  // the successor's owner has released the lock
    PassLock(next);
  }
}

void
MCSLock::PassLock(  //
    MCSLock* const qnode) noexcept
{
  const auto this_ptr = reinterpret_cast<uint64_t>(qnode);
  auto next_ptr = qnode->LockWord().load(kAcquire) & kPtrMask;
  if (next_ptr == kNull) {  // this is the tail node
    auto cur = LockWord().load(kRelaxed);
    while ((cur & kPtrMask) == this_ptr) {
      if (cur & kSMask) {  // the shared lock holders take over this node
        if (LockWord().compare_exchange_weak(cur, cur ^ kIXLock, kRelease, kRelaxed)) return;
      } else if (LockWord().compare_exchange_weak(cur, kNull, kAcqRel, kRelaxed)) {
        PushQNode(qnode);
        return;
      }
      CPP_UTILITY_SPINLOCK_HINT
    }

    while (true) {  // wait until successor fills in its next field
      next_ptr = qnode->LockWord().load(kAcquire) & kPtrMask;
      if (next_ptr) break;
      CPP_UTILITY_SPINLOCK_HINT
    }
  }

  auto* const next = reinterpret_cast<MCSLock*>(next_ptr);
  if ((next->LockWord().fetch_xor(kIXLock, kAcqRel) & kLockMask) == kIXLock) {
    PushQNode(qnode);
  }
}

/*############################################################################*
 * Shared-with-intent-exclusive lock guards
 *############################################################################*/

auto
MCSLock::SIXGuard::DowngradeToS() noexcept  //
    -> SGuard
{
  if (!dest_) [[unlikely]] {
    return SGuard{};
  }

  // join the shared lock holders that take over this node, and then release
  // the SIX lock as usual (i.e., the predecessor's last shared lock holder
  // may pass this node instead of this thread)
  auto* const lock = std::exchange(dest_, nullptr);
  const auto this_ptr = reinterpret_cast<uint64_t>(ctx_.qnode);
  auto next_ptr = ctx_.qnode->LockWord().load(kAcquire) & kPtrMask;
  if (next_ptr == kNull) {  // this is the tail node
    auto cur = lock->LockWord().load(kRelaxed);
    while ((cur & kPtrMask) == this_ptr) {
      if (lock->LockWord().compare_exchange_weak(cur, cur + kSLock, kRelaxed, kRelaxed)) {
        lock->UnlockSIX(ctx_.qnode);
        return SGuard{lock, ctx_.qnode};
      }
      CPP_UTILITY_SPINLOCK_HINT
    }

    while (true) {  // wait until successor fills in its next field
      next_ptr = ctx_.qnode->LockWord().load(kAcquire) & kPtrMask;
      if (next_ptr) break;
      CPP_UTILITY_SPINLOCK_HINT
    }
  }

  reinterpret_cast<MCSLock*>(next_ptr)->LockWord().fetch_add(kSLock, kRelaxed);
  lock->UnlockSIX(ctx_.qnode);
  return SGuard{lock, ctx_.qnode};
}

}  // namespace dbgroup::lock
