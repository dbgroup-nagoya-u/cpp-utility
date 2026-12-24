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

#ifndef CPP_UTILITY_DBGROUP_LOCK_COMPONENT_QUEUE_NODE_HOLDER_HPP_
#define CPP_UTILITY_DBGROUP_LOCK_COMPONENT_QUEUE_NODE_HOLDER_HPP_

// C++ standard libraries
#include <atomic>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <span>

// local sources
#include "dbgroup/constants.hpp"
#include "dbgroup/lock/utility.hpp"

namespace dbgroup::lock::component
{
/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @brief Reserve a unique ID in a given bitmap.
 *
 * This function searches the bitmap from a position based on the hash of the
 * current thread's ID. It is defined out of line because it is called only
 * when thread local caches are empty.
 *
 * @param bitmap A bitmap whose set bits represent reserved IDs. Its size must
 * be a power of two.
 * @return A reserved ID.
 * @note This function spins until it finds an unreserved ID.
 */
auto ReserveID(                                       //
    std::span<std::atomic_uint64_t> bitmap) noexcept  //
    -> uint32_t;

/**
 * @brief Wait until a successor fills in the next field of a given queue node.
 *
 * @tparam QNode A class of queue nodes with an atomic pointer `next`.
 * @param qnode A queue node to be linked by its successor.
 * @return The successor.
 */
template <class QNode>
auto
WaitForSuccessor(                       //
    const QNode* const qnode) noexcept  //
    -> QNode*
{
  while (true) {
    auto* const next = qnode->next.load(kAcquire);
    if (next) return next;
    CPP_UTILITY_SPINLOCK_HINT
  }
}

/**
 * @brief A class for managing thread local QIDs.
 *
 * This class is trivially destructible so that accessing a thread-local
 * instance does not require guard checks. Instead, a thread-local releaser is
 * registered when the instance caches a QID for the first time, and it returns
 * the cached QIDs at thread exit.
 *
 * @note Each thread must have at most one instance per template arguments
 * (i.e., use this class only as a thread-local variable).
 */
template <class QNode, size_t kMaxQueueNodeNum = k64Ki>
class QueueNodeHolder
{
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  constexpr QueueNodeHolder() noexcept = default;

  // forbid any copying/moving
  QueueNodeHolder(const QueueNodeHolder&) = delete;
  QueueNodeHolder(QueueNodeHolder&&) = delete;
  auto operator=(const QueueNodeHolder&) -> QueueNodeHolder& = delete;
  auto operator=(QueueNodeHolder&&) -> QueueNodeHolder& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~QueueNodeHolder() = default;

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @param qid A target QID.
   * @return The corresponding queue node.
   */
  static constexpr auto
  GetQNode(                   //
      uint32_t qid) noexcept  //
      -> QNode*
  {
    return &qnodes_[qid];
  }

  /**
   * @return A cached QID if exist or a newly reserved one otherwise.
   */
  auto
  GetQID() noexcept  //
      -> uint32_t
  {
    return (cnt_ > 0) ? qid_arr_[--cnt_] : ReserveID(id_buf_);
  }

  /**
   * @brief Retain or release a given QID.
   *
   * @param qid A qid to be retained or released.
   */
  void
  ReleaseQID(  //
      const uint32_t qid) noexcept
  {
    qnodes_[qid].next.store(nullptr, kRelaxed);
    if (cnt_ < cap_) {  // `cap_` is zero until a releaser is registered
      qid_arr_[cnt_++] = qid;
    } else {
      ReleaseQIDSlow(qid);
    }
  }

 private:
  /*##########################################################################*
   * Internal classes
   *##########################################################################*/

  /**
   * @brief A class for returning cached QIDs at thread exit.
   *
   */
  class Releaser
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    /**
     * @param holder The holder of the current thread.
     */
    constexpr explicit Releaser(  //
        QueueNodeHolder* const holder) noexcept
        : holder_{holder}
    {
    }

    // forbid any copying/moving
    Releaser(const Releaser&) = delete;
    Releaser(Releaser&&) = delete;
    auto operator=(const Releaser&) -> Releaser& = delete;
    auto operator=(Releaser&&) -> Releaser& = delete;

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    /**
     * @brief Invalidate the cache and return the cached QIDs.
     *
     * After this destructor, the holder neither caches QIDs nor registers a
     * releaser again, so lock operations in later thread-local destructors
     * allocate and free QIDs directly.
     */
    ~Releaser()
    {
      holder_->cap_ = 0;
      holder_->released_ = true;
      for (uint32_t i = 0; i < holder_->cnt_; ++i) {
        FreeQID(holder_->qid_arr_[i]);
      }
      holder_->cnt_ = 0;
    }

    /*########################################################################*
     * Public APIs
     *########################################################################*/

    /**
     * @return The holder to be released.
     */
    [[nodiscard]]
    constexpr auto
    GetHolder() const noexcept  //
        -> const QueueNodeHolder*
    {
      return holder_;
    }

   private:
    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief The holder of the current thread.
    QueueNodeHolder* holder_{};
  };

  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief The number of bits in one word.
  static constexpr uint32_t kBitNum = 64;

  /// @brief The maximum number of thread local queue nodes.
  static constexpr uint32_t kMaxTLSNum = 8;

  /// @brief The size of a buffer for managing queue node IDs.
  static constexpr uint32_t kIDBufSize = kMaxQueueNodeNum / kBitNum;

  /*##########################################################################*
   * Internal APIs
   *##########################################################################*/

  /**
   * @brief Cache or free a QID when the cache is full or not yet available.
   *
   * When this holder caches a QID for the first time, this function registers
   * a releaser of this thread. Note that a thread may cache QIDs allocated by
   * other threads (e.g., when a lock guard is moved to another thread).
   *
   * @param qid A QID to be cached or freed.
   */
  [[gnu::noinline]]
  void
  ReleaseQIDSlow(  //
      const uint32_t qid) noexcept
  {
    if (cap_ == 0 && !released_) {
      thread_local const Releaser releaser{this};
      assert(releaser.GetHolder() == this);  // one holder per thread
      cap_ = kMaxTLSNum;
      qid_arr_[cnt_++] = qid;
      return;
    }
    FreeQID(qid);  // the cache is full or this thread is exiting
  }

  /**
   * @brief Retain a QID for reusing in the future.
   *
   * @param qid A QID to be reused.
   */
  static void
  FreeQID(  //
      const uint32_t qid) noexcept
  {
    constexpr uint32_t kFlagMask = kBitNum - 1U;
    id_buf_[qid / kBitNum].fetch_xor(1UL << (qid & kFlagMask), kRelease);
  }

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  static_assert(std::has_single_bit(kIDBufSize), "ReserveID requires a power-of-two bitmap.");

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The number of QIDs in a thread local storage.
  uint32_t cnt_{};

  /// @brief The capacity of the cache (zero before registration and at exit).
  uint32_t cap_{};

  /// @brief A flag for indicating the releaser of this thread has run.
  bool released_{};

  /// @brief Thread local QIDs.
  uint32_t qid_arr_[kMaxTLSNum] = {};

  /*##########################################################################*
   * Static variables
   *##########################################################################*/
  // NOLINTBEGIN

  /// @brief The actual queue nodes.
  static inline QNode qnodes_[kMaxQueueNodeNum] = {};

  /// @brief The container of queue node IDs.
  alignas(kVMPageSize) static inline std::atomic_uint64_t id_buf_[kIDBufSize] = {};

  // NOLINTEND
};

}  // namespace dbgroup::lock::component

#endif  // CPP_UTILITY_DBGROUP_LOCK_COMPONENT_QUEUE_NODE_HOLDER_HPP_
