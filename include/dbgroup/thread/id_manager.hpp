/*
 * Copyright 2023 Database Group, Nagoya University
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

#ifndef CPP_UTILITY_DBGROUP_THREAD_ID_MANAGER_HPP_
#define CPP_UTILITY_DBGROUP_THREAD_ID_MANAGER_HPP_

// C++ standard libraries
#include <cstddef>
#include <limits>
#include <memory>

namespace dbgroup::thread
{
/**
 * @brief A singleton class for managing IDs for each thread.
 *
 */
class IDManager
{
 public:
  /*##########################################################################*
   * No constructors and destructor
   *##########################################################################*/

  IDManager() = delete;
  ~IDManager() = delete;

  IDManager(const IDManager&) = delete;
  IDManager(IDManager&&) = delete;

  auto operator=(const IDManager&) -> IDManager& = delete;
  auto operator=(IDManager&&) -> IDManager& = delete;

  /*##########################################################################*
   * Public static utilities
   *##########################################################################*/

  /**
   * @return The maximum number of worker threads.
   */
  [[nodiscard]]
  static auto GetMaxThreadNum() noexcept  //
      -> size_t;

  /**
   * @brief Set the maximum number of worker threads.
   *
   * @param thread_num The expected number of threads.
   * @throw std::out_of_range if `thread_num` is zero or exceeds the thread
   * capacity.
   */
  static void SetMaxThreadNum(  //
      size_t thread_num);

  /**
   * @return The unique thread ID in [0, `IDManager::GetMaxThreadNum()`).
   * @throw std::range_error if all the thread IDs are reserved.
   * @throw std::logic_error if this thread has released its ID at exit (e.g.,
   * calls in thread-local destructors).
   */
  [[nodiscard]]
  static auto
  GetThreadID()  //
      -> size_t
  {
    const auto id = tls_id_;
    if (id == kNoID) [[unlikely]] {
      return AssignID();
    }
    return id;
  }

  /**
   * @brief Check whether a living thread reserves a given thread ID.
   *
   * Since any thread can call this function, it is useful for checking the
   * aliveness of owners of thread-local resources indexed by thread IDs.
   *
   * @param id A thread ID to be checked.
   * @retval true if a living thread reserves the given ID.
   * @retval false otherwise.
   * @note The result may be stale if a thread with the given ID is starting or
   * exiting concurrently.
   */
  [[nodiscard]]
  static auto IsReserved(  //
      size_t id) noexcept  //
      -> bool;

  /**
   * @return A weak pointer object to check heart beats of the current thread.
   * @deprecated Use `IDManager::IsReserved` instead. Assigning a returned
   * object to a shared variable while other threads check it causes data
   * races.
   */
  [[nodiscard, deprecated("use IDManager::IsReserved() instead")]]
  static auto GetHeartBeat()  //
      -> std::weak_ptr<size_t>;

 private:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief A sentinel value for indicating no thread ID is cached.
  static constexpr size_t kNoID = std::numeric_limits<size_t>::max();

  /*##########################################################################*
   * Internal classes
   *##########################################################################*/

  /**
   * @brief A class for managing heart beats of threads.
   *
   * This class is used with thread local storages and stops heart beats of the
   * corresponding thread when it has exited.
   */
  class HeartBeater
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    constexpr HeartBeater() noexcept = default;

    HeartBeater(const HeartBeater&) = delete;
    HeartBeater(HeartBeater&&) = delete;

    auto operator=(const HeartBeater& obj) -> HeartBeater& = delete;
    auto operator=(HeartBeater&&) -> HeartBeater& = delete;

    /*########################################################################*
     * Public destructor
     *########################################################################*/

    /**
     * @brief Destroy the object.
     *
     * This destructor invalidates the cached thread ID and removes the heart
     * beat and thread reservation flags.
     */
    ~HeartBeater();

    /*########################################################################*
     * Public getters
     *########################################################################*/

    /**
     * @return A weak pointer object to check heart beats of this object.
     */
    [[nodiscard]]
    auto GetHeartBeat() const noexcept  //
        -> std::weak_ptr<size_t>;

    /*########################################################################*
     * Public setters
     *########################################################################*/

    /**
     * @brief Set a unique thread ID to this object.
     *
     * @param id The thread ID to be assigned.
     */
    void SetID(  //
        size_t id);

   private:
    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief The assigned ID for this object.
    std::shared_ptr<size_t> id_{};
  };

  /*##########################################################################*
   * Internal static utilities
   *##########################################################################*/

  /**
   * @return The reference to the heart beater of the current thread.
   * @note This function does not assign a thread ID.
   */
  [[nodiscard]]
  static auto GetHeartBeater()  //
      -> HeartBeater&;

  /**
   * @brief Assign a unique thread ID to the current thread and cache it.
   *
   * @return The thread ID of the current thread.
   * @throw std::range_error if all the thread IDs are reserved.
   * @throw std::logic_error if this thread has released its ID at exit.
   */
  static auto AssignID()  //
      -> size_t;

  /**
   * @brief Throw an exception for calls after this thread has released its ID.
   *
   * @throw std::logic_error always.
   */
  [[noreturn]]
  static void ThrowIDReleased();

  /**
   * @brief Throw an exception for failures in assigning thread IDs.
   *
   * @throw std::range_error always.
   */
  [[noreturn]]
  static void ThrowIDExhausted();

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The cached thread ID of the current thread for the fast path.
  inline static thread_local size_t tls_id_{kNoID};  // NOLINT
};

}  // namespace dbgroup::thread

#endif  // CPP_UTILITY_DBGROUP_THREAD_ID_MANAGER_HPP_
