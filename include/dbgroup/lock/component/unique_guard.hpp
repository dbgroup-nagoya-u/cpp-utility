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

#ifndef CPP_UTILITY_DBGROUP_LOCK_COMPONENT_UNIQUE_GUARD_HPP_
#define CPP_UTILITY_DBGROUP_LOCK_COMPONENT_UNIQUE_GUARD_HPP_

// C++ standard libraries
#include <cstdint>
#include <utility>

namespace dbgroup::lock::component
{
/*############################################################################*
 * Lock modes
 *############################################################################*/

/// @brief A tag for shared locks.
struct SMode {
};

/// @brief A tag for shared-with-intent-exclusive locks.
struct SIXMode {
};

/// @brief A tag for exclusive locks.
struct XMode {
};

/*############################################################################*
 * Guard contexts
 *############################################################################*/

/// @brief A context for guards without additional states.
struct NoContext {
};

/// @brief A context for guards with a version.
struct Version {
  /// @brief A version when creating a guard.
  uint32_t ver;
};

/// @brief A context for exclusive guards with versions.
struct XVersions {
  /// @brief A version when creating a guard.
  uint32_t old_ver;

  /// @brief A version written when releasing a lock.
  uint32_t new_ver;
};

/**
 * @brief A context for guards with a queue node.
 *
 * @tparam QNode A class of queue nodes.
 */
template <class QNode>
struct QNodeRef {
  /// @brief The corresponding queue node for unlocking.
  QNode* qnode;
};

/// @brief A context for guards with a queue node ID and a version.
struct QIDVersion {
  /// @brief The corresponding queue node for unlocking.
  uint64_t qid;

  /// @brief A version when creating a guard.
  uint32_t ver;
};

/// @brief A context for exclusive guards with a queue node ID and versions.
struct QIDXVersions {
  /// @brief The corresponding queue node for unlocking.
  uint64_t qid;

  /// @brief A version when creating a guard.
  uint32_t old_ver;

  /// @brief A version written when releasing a lock.
  uint32_t new_ver;
};

/*############################################################################*
 * Guard classes
 *############################################################################*/

/**
 * @brief A base class of scoped lock guards with unique ownership.
 *
 * This class releases a held lock by calling `Lock::Unlock<Mode>(ctx)` when it
 * is destroyed or overwritten, so `Lock` must declare this class as a friend.
 *
 * @tparam Lock A class of target locks.
 * @tparam Mode A tag for representing the mode of a held lock.
 * @tparam Context A class of additional states for unlocking.
 */
template <class Lock, class Mode, class Context = NoContext>
class UniqueGuard
{
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  constexpr UniqueGuard() noexcept = default;

  UniqueGuard(const UniqueGuard&) = delete;

  constexpr UniqueGuard(  //
      UniqueGuard&& obj) noexcept
      : dest_{std::exchange(obj.dest_, nullptr)}
      , ctx_{obj.ctx_}
  {
  }

  auto operator=(const UniqueGuard&) -> UniqueGuard& = delete;

  auto
  operator=(                       //
      UniqueGuard&& rhs) noexcept  //
      -> UniqueGuard&
  {
    // take over the lock before releasing the current one for self-assignment
    auto* const dest = std::exchange(rhs.dest_, nullptr);
    const auto ctx = rhs.ctx_;
    Release();
    dest_ = dest;
    ctx_ = ctx;
    return *this;
  }

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  /**
   * @brief Destroy this instance and release a lock if holding.
   *
   */
  ~UniqueGuard() { Release(); }

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @retval true if this instance has the lock ownership.
   * @retval false otherwise.
   */
  constexpr explicit
  operator bool() const noexcept
  {
    return dest_;
  }

 protected:
  /*##########################################################################*
   * Internal constructors
   *##########################################################################*/

  /**
   * @param dest The address of a target lock.
   * @param args Arguments for initializing a context in place.
   * @note The context is initialized in place to keep the generated code the
   * same as guards with individual member variables.
   */
  template <class... Args>
  constexpr explicit UniqueGuard(  //
      Lock* const dest,
      const Args... args) noexcept
      : dest_{dest}
      , ctx_{args...}
  {
  }

  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @brief Release a lock if holding.
   *
   */
  void
  Release() noexcept
  {
    if (dest_) {
      dest_->template Unlock<Mode>(ctx_);
    }
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The address of a target lock.
  Lock* dest_{};

  /// @brief Additional states for unlocking.
  [[no_unique_address]] Context ctx_{};
};

}  // namespace dbgroup::lock::component

#endif  // CPP_UTILITY_DBGROUP_LOCK_COMPONENT_UNIQUE_GUARD_HPP_
