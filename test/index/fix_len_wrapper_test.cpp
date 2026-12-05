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
#include "dbgroup/index/fix_len_wrapper.hpp"

// C++ standard libraries
#include <cstddef>
#include <cstdint>
#include <tuple>
#include <utility>
#include <vector>

// external libraries
#include <gtest/gtest.h>

namespace dbgroup::index::test
{
/*############################################################################*
 * Mock indexes
 *############################################################################*/

/**
 * @brief An index that only records the arguments of bulkloading.
 *
 */
struct BulkloadRecorder {
  /*##########################################################################*
   * Public type declarations
   *##########################################################################*/

  using KeyType = uint64_t;
  using PayloadType = uint64_t;
  using PayloadBuf = uint64_t;

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @brief Record the given arguments.
   *
   * @tparam Entry A container for a key/payload pair.
   * @param entries All entries for bulkload.
   * @param thread_num The number of threads used for bulkload.
   * @param leaf_fill A fill factor for leaf nodes.
   * @param inner_fill A fill factor for internal nodes.
   * @param extra An index-specific parameter.
   */
  template <class Entry>
  void
  Bulkload(  //
      const std::vector<Entry>& entries,
      const size_t thread_num = 1,
      const double leaf_fill = 1.0,
      const double inner_fill = 1.0,
      const size_t extra = 0)
  {
    entry_num = entries.size();
    args = {thread_num, leaf_fill, inner_fill, extra};
  }

  /*##########################################################################*
   * Public member variables
   *##########################################################################*/

  /// @brief The number of bulkloaded entries.
  size_t entry_num{};

  /// @brief The recorded arguments other than entries.
  std::tuple<size_t, double, double, size_t> args{};
};

/// @brief A wrapper of the mock index.
using Wrapper = FixLenWrapper<BulkloadRecorder>;

/// @brief A class of bulkload entries.
using Entry = std::tuple<uint64_t, uint64_t, size_t>;

/**
 * @brief A concept for checking the wrapper accepts given bulkload arguments.
 *
 * @tparam Args Classes of the arguments other than entries.
 */
template <class... Args>
concept CanBulkload = requires(Wrapper& w, const std::vector<Entry>& e, Args&&... args) {
  w.Bulkload(e, std::forward<Args>(args)...);
};

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST(FixLenWrapperTest, BulkloadUsesDefaultArgumentsOfIndex)
{
  const std::vector<Entry> entries{{1, 1, sizeof(uint64_t)}, {2, 2, sizeof(uint64_t)}};
  Wrapper wrapper{};
  wrapper.Bulkload(entries);

  const auto& index = wrapper.GetIndex();
  EXPECT_EQ(index.entry_num, entries.size());
  EXPECT_EQ(index.args, std::make_tuple(1UL, 1.0, 1.0, 0UL));
}

TEST(FixLenWrapperTest, BulkloadForwardsAllArgumentsToIndex)
{
  const std::vector<Entry> entries{{1, 1, sizeof(uint64_t)}};
  Wrapper wrapper{};
  wrapper.Bulkload(entries, 4, 0.5, 0.75, 256);

  const auto& index = wrapper.GetIndex();
  EXPECT_EQ(index.entry_num, entries.size());
  EXPECT_EQ(index.args, std::make_tuple(4UL, 0.5, 0.75, 256UL));
}

TEST(FixLenWrapperTest, BulkloadRejectsArgumentsUnsupportedByIndex)
{
  // the wrapper accepts only the arguments that the index accepts
  EXPECT_TRUE((CanBulkload<size_t, double, double, size_t>));
  EXPECT_FALSE((CanBulkload<size_t, double, double, size_t, size_t>));
  EXPECT_FALSE((CanBulkload<std::vector<int>>));
}

}  // namespace dbgroup::index::test
