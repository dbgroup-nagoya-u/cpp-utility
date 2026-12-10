# `::dbgroup::benchmark`

- [class AcknowledgedCounter](#class-acknowledgedcounter)
    - [Example of Usages](#example-of-usages)
- [class PhaseSchedule and PhaseTracker](#class-phaseschedule-and-phasetracker)
    - [Example of Usages](#example-of-usages-1)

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

## class PhaseSchedule and PhaseTracker

These classes are useful for workloads that change over time, such as moving hot spots. `PhaseSchedule` holds the durations of phases and is shared among threads, and each thread checks its current phase by using its own `PhaseTracker`.

- The start time of a schedule is set when any tracker reads the clock first (e.g., when a benchmark starts), so all threads switch phases at the same time.
- A tracker reads the clock once per a given number of calls (64 by default) and caches the current phase and elapsed time. In our environment, `PhaseTracker::GetPhase` took about 3 ns per call, whereas reading the clock took about 36 ns. Note that switching phases may be delayed by the interval, so decrease it if each operation takes a long time.
- `PhaseTracker::GetPhase` returns the number of phases after all the phases have finished, and `PhaseTracker::IsFinished` checks it.
- `PhaseTracker::GetElapsedTime` returns the elapsed time from the start as of the last clock reading, which is useful for workloads changing continuously (e.g., moving a hot spot gradually).

Note that a tracker refers to a schedule, so the schedule must outlive its trackers. The constructor of `PhaseSchedule` throws `std::runtime_error` if no phases are given or a phase has a non-positive duration.

### Example of Usages

```cpp
// C++ standard libraries
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <thread>
#include <vector>

// our libraries
#include <dbgroup/benchmark/phase_schedule.hpp>
#include <dbgroup/random/key_selector.hpp>
#include <dbgroup/random/splitmix64.hpp>

auto
main(  //
    const int argc,
    const char *argv[])  //
    -> int
{
  constexpr uint64_t kKeyNum = 1'000'000;
  constexpr size_t kThreadNum = 8;
  using std::chrono::milliseconds;

  // a hot spot moves to another position every 100 ms
  ::dbgroup::benchmark::PhaseSchedule schedule{{milliseconds{100}, milliseconds{100}}};
  const std::vector<::dbgroup::random::ZipfianKeySelector> selectors{
      ::dbgroup::random::ZipfianKeySelector{kKeyNum, 1.0, 0},
      ::dbgroup::random::ZipfianKeySelector{kKeyNum, 1.0, 1},
  };

  auto worker = [&](const size_t thread_id) {
    ::dbgroup::benchmark::PhaseTracker tracker{schedule};
    ::dbgroup::random::SplitMix64 rand_engine{thread_id};
    for (auto phase = tracker.GetPhase(); phase < selectors.size(); phase = tracker.GetPhase()) {
      const auto pos = selectors[phase](rand_engine);
      // ... access a record at the position ...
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
