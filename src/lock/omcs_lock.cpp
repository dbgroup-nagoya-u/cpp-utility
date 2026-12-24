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
#include "dbgroup/lock/omcs_lock.hpp"

// C++ standard libraries
#include <atomic>
#include <cstdint>

// local sources
#include "dbgroup/constants.hpp"
#include "dbgroup/lock/component/queue_node_holder.hpp"
#include "dbgroup/lock/utility.hpp"

namespace dbgroup::lock
{
/*############################################################################*
 * Static variables
 *############################################################################*/

thread_local OMCSLock::QNodeHolder OMCSLock::tls_holder_{};  // NOLINT

/*############################################################################*
 * Internal APIs
 *############################################################################*/

auto
OMCSLock::AcquireS(  //
    uint32_t& ver,
    const uint32_t mask) noexcept  //
    -> SGuard
{
  uint64_t cur{};
  const auto lock = LockWord();
  const auto expected = ver;
  SpinWithYield([&]() noexcept -> bool {
    // the acquire load is required because the caller continues optimistic reads
    // with the loaded version if the verification fails
    cur = lock.load(kAcquire);
    return ((static_cast<uint32_t>(cur) ^ expected) & mask)
           || ((cur & kXLock) == 0
               && lock.compare_exchange_weak(cur, cur + kSLock, kAcquire, kRelaxed));
  });

  const auto cur_ver = static_cast<uint32_t>(cur);
  if ((expected ^ cur_ver) & mask) {
    ver = cur_ver;
    return SGuard{};
  }
  return SGuard{this, cur_ver};
}

auto
OMCSLock::AcquireSIX(  //
    uint32_t& ver,
    const uint32_t mask) noexcept  //
    -> SIXGuard
{
  const auto qid = tls_holder_.GetQID();
  const auto qid_bits = static_cast<uint64_t>(qid) << kQIDShift;
  auto* const qnode = new (QNodeHolder::GetQNode(qid)) QNode{};

  // use acquire loads because the caller continues optimistic reads with the
  // loaded version if the verification fails
  auto cur = LockWord().load(kAcquire);
  while (true) {
    const auto cur_ver = static_cast<uint32_t>(cur);
    if ((ver ^ cur_ver) & mask) {
      ver = cur_ver;
      tls_holder_.ReleaseQID(qid);
      return SIXGuard{};
    }
    // replace the tail, keeping the X flag, the shared lock counter, and the version
    const auto new_tail = (cur & ~kQIDMask) | qid_bits | kIXLock;
    if (LockWord().compare_exchange_weak(cur, new_tail, kAcqRel, kAcquire)) break;
    CPP_UTILITY_SPINLOCK_HINT
  }

  if (cur & kIXLock) {
    // wait until predecessor gives up the lock
    auto* const pred_qnode = QNodeHolder::GetQNode((cur & kQIDMask) >> kQIDShift);
    pred_qnode->next.store(qnode, kRelease);
    // the acquire load also makes the following load read the latest version
    const auto* const hold_lock = &(qnode->hold_lock);
    SpinWithYield([&]() noexcept -> bool { return hold_lock->load(kAcquire); });
    cur = LockWord().load(kAcquire);
  }

  const auto cur_ver = static_cast<uint32_t>(cur);
  if ((ver ^ cur_ver) & mask) {
    ver = cur_ver;
    UnlockSIX(qid);
    return SIXGuard{};
  }
  return SIXGuard{this, qid, cur_ver};
}

void
OMCSLock::UnlockSIX(  //
    const uint64_t qid) noexcept
{
  auto* const qnode = QNodeHolder::GetQNode(qid);

  auto* next_ptr = qnode->next.load(kAcquire);
  if (!next_ptr) {  // this is the tail node
    auto cur = LockWord().load(kRelaxed);
    while (((cur & kQIDMask) >> kQIDShift) == qid) {
      // clear the queue, keeping the shared lock counter and the version
      const auto unlock = cur & ~(kIXLock | kQIDMask);
      if (LockWord().compare_exchange_weak(cur, unlock, kRelease, kRelaxed)) {
        tls_holder_.ReleaseQID(qid);
        return;
      }
      CPP_UTILITY_SPINLOCK_HINT
    }
    next_ptr = component::WaitForSuccessor(qnode);
  }

  next_ptr->hold_lock.store(true, kRelease);
  tls_holder_.ReleaseQID(qid);
}

/*############################################################################*
 * Optimistic lock guards
 *############################################################################*/

void
OMCSLock::OptGuard::FallBackToSLock() noexcept
{
  uint64_t cur{};
  const auto lock = dest_->LockWord();
  auto& has_lock = has_lock_;
  SpinWithYield([&]() noexcept -> bool {
    cur = lock.load(kAcquire);
    while ((cur & kXLock) == 0) {
      if (cur & kSMask) return true;  // the S lock holders keep the version
      has_lock = lock.compare_exchange_weak(cur, cur + kSLock, kAcquire, kAcquire);
      if (has_lock) return true;
    }
    return false;  // wait for the X lock to be released
  });
  ver_ = static_cast<uint32_t>(cur);
  retry_num_ = 0;
}

}  // namespace dbgroup::lock
