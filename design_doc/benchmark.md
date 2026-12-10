# `::dbgroup::benchmark`

- [class AcknowledgedCounter](#class-acknowledgedcounter)
    - [Example of Usages](#example-of-usages)

## class AcknowledgedCounter

This class issues sequential IDs to worker threads and counts the IDs that have been acknowledged without gaps. This is useful for workloads that insert new records during benchmarking, such as YCSB-D/E: a worker issues an ID for a new record, inserts the record, and acknowledges the ID; other workers can then safely choose existing records from $[0, n)$, where $n$ is the count of this class. Combined with `::dbgroup::random::Permutation`, the IDs can be mapped to keys in a predefined dataset.

To avoid frequent accesses to shared cache lines, this class works lazily as follows.

- Each thread reserves a block of IDs (64 IDs by default) at once and issues them locally.
- Each thread publishes its progress (i.e., the smallest ID that it may acknowledge in the future) in its own cache line.
- The count is the minimum of the threads' progress and the next ID to be reserved. Only one thread computes it once per a synchronization interval (10 ms by default), and the other threads refresh their thread-local caches at the same interval.

As a result, the count may be behind the actual one by about the number of threads times the block size or by the synchronization interval. Note that the count never exceeds the actual one, so readers never choose IDs that have not been acknowledged.

Note that each thread must acknowledge an issued ID before issuing the next one. A thread that stops issuing IDs halfway through its block blocks the count, so all threads should issue IDs at similar rates. The constructor throws `std::runtime_error` if the maximum count is less than the initial one or the number of threads or the block size is zero.

### Example of Usages

```cpp
// C++ standard libraries
#include <cstddef>
#include <cstdint>
#include <thread>
#include <vector>

// our libraries
#include <dbgroup/benchmark/acknowledged_counter.hpp>

auto
main(  //
    const int argc,
    const char *argv[])  //
    -> int
{
  constexpr uint64_t kInitCount = 1'000'000;  // the number of loaded records
  constexpr uint64_t kMaxCount = 2'000'000;   // the number of records in a dataset
  constexpr size_t kThreadNum = 8;

  ::dbgroup::benchmark::AcknowledgedCounter counter{kInitCount, kMaxCount, kThreadNum};

  auto worker = [&](const size_t thread_id) {
    for (size_t i = 0; i < 100'000; ++i) {
      // choose an existing record from [0, count)
      const auto count = counter.GetCount(thread_id);
      // ... read a record ...

      // insert a new record
      const auto id = counter.Issue(thread_id);
      if (!id.has_value()) break;  // all the records in a dataset have been inserted
      // ... insert a record ...
      counter.Acknowledge(thread_id, *id);
    }
  };

  std::vector<std::thread> threads{};
  for (size_t i = 0; i < kThreadNum; ++i) {
    threads.emplace_back(worker, i);
  }
  for (auto &t : threads) {
    t.join();
  }

  return 0;
}
```
