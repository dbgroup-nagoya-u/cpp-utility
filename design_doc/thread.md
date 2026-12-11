# `::dbgroup::thread`

- [class IDManager](#class-idmanager)
    - [Example of Usages](#example-of-usages)
- [class EpochManager](#class-epochmanager)
- [Thread Affinity](#thread-affinity)
    - [Example of Usages](#example-of-usages-1)

## class IDManager

This class manages thread IDs in a single process and has the following APIs.

The `IDManager::GetThreadID` function returns a unique thread ID in [0, `IDManager::GetMaxThreadNum()`). Since the assigned thread ID is maintained in the thread's local storage, this function always returns the same ID for the same thread, and the ID is released when the thread exits. The maximum number of threads is initialized with `DBGROUP_MAX_THREAD_NUM` (twice the number of logical cores, but at least 32, if it is not specified), and you can change it using the `IDManager::SetMaxThreadNum` function during process initialization. The upper limit of the maximum number of threads (i.e., the capacity of thread IDs) is the virtual page size (`DBGROUP_VIRTUAL_PAGE_SIZE`), but it is enlarged to a multiple of the virtual page size if `DBGROUP_MAX_THREAD_NUM` exceeds it. If all IDs are reserved, `IDManager::GetThreadID` throws `std::range_error`.

The `IDManager::IsReserved` function checks whether a living thread reserves a given thread ID. Since any thread can call this function, it is useful for checking the aliveness of owners of thread-local resources indexed by thread IDs. Note that the result may be stale if a thread with the given ID is starting or exiting concurrently.

The `IDManager::GetHeartBeat` function is deprecated and will be removed in a future release. Assigning a returned `std::weak_ptr<size_t>` instance to a shared variable while other threads check it causes data races, so use `IDManager::IsReserved` instead.

### Example of Usages

```cpp
// C++ standard libraries
#include <atomic>
#include <chrono>
#include <iostream>
#include <mutex>
#include <thread>

// our libraries
#include "dbgroup/thread/id_manager.hpp"

auto
main(  //
    const int argc,
    const char *argv[])  //
    -> int
{
  size_t id{0};
  std::atomic_bool assigned{false};
  std::mutex mtx{};

  // acquire a lock to prevent a worker thread
  std::unique_lock lock{mtx};

  // create a thread and get its ID
  std::thread t{[&] {
    id = ::dbgroup::thread::IDManager::GetThreadID();
    assigned = true;
    std::lock_guard block{mtx};
  }};
  while (!assigned) {
    std::this_thread::sleep_for(std::chrono::microseconds{1});
  }

  // check the thread ID and aliveness
  std::cout << "id: " << id << std::endl  //
            << "thread alive: " << ::dbgroup::thread::IDManager::IsReserved(id) << std::endl;

  // the worker thread exits
  lock.unlock();
  t.join();

  // check the ID is released
  std::cout << "thread alive: " << ::dbgroup::thread::IDManager::IsReserved(id) << std::endl;

  return 0;
}
```

This snippet returns the following result (the ID changes each time it is run).

```txt
id: 5
thread alive: 1
thread alive: 0
```

## class EpochManager

This class supports epoch management for multithreaded software.

A class object has a unique global epoch, and an internal thread advances it at a fixed interval given to the constructor. You can also give a callback function to compute a new global epoch. Worker threads can obtain the current epoch using the `GetCurrentEpoch` function.

The `CreateEpochGuard` function provides epoch protection for each thread with the scoped locking pattern. Worker threads can obtain the oldest protected epoch with the `GetMinEpoch` function. Note that each thread must not nest epoch guards of the same manager. Since an epoch manager allocates thread-local fields based on `IDManager::GetMaxThreadNum()` at its construction, set the maximum number of threads before constructing epoch managers; otherwise, `CreateEpochGuard` may throw `std::out_of_range`.

## Thread Affinity

`dbgroup/thread/affinity.hpp` provides utilities for pinning threads to logical CPUs according to the topology of CPUs. `CPUTopology::Load` reads the locations of logical CPUs (NUMA nodes, packages, last-level cache (LLC) groups, physical cores, and core types of hybrid CPUs) from Linux's sysfs. Since it reads the CPUs sharing the LLC directly (`cache/index*/shared_cpu_list`), it does not depend on CPU vendors: it handles CCXs/CCDs of AMD CPUs, sockets (or sub-NUMA clusters) of Intel CPUs, and the other architectures in the same manner. Logical CPUs are restricted to those allowed for the current process, so this class works with `numactl`, `taskset`, and cpusets of containers. On platforms other than Linux, the topology is empty and `PinCurrentThread` does nothing.

`CPUTopology::GetPlacement` returns the order of logical CPUs for pinning threads, and the i-th thread should be pinned to `placement[i % placement.size()]` (i.e., oversubscribed threads are assigned in the same order again). Both policies use physical cores first and their SMT siblings last. On hybrid CPUs, performance cores are used before efficient cores.

- `AffinityPolicy::kCompact` fills an LLC group, then the next one in the same NUMA node, and then the next NUMA node. This is suitable for measuring scalability, where threads communicate through the nearest caches as long as possible.
- `AffinityPolicy::kScatter` uses LLC groups in a round-robin manner, alternating NUMA nodes. This is suitable for maximizing the LLC capacity available to each thread.

For example, on an AMD-like CPU with two CCXs of four cores each (logical CPUs 0-3 and 4-7, and their SMT siblings 8-11 and 12-15), the placements are as follows.

| Policy  | Placement                                            |
| ------- | ---------------------------------------------------- |
| compact | 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15 |
| scatter | 0, 4, 1, 5, 2, 6, 3, 7, 8, 12, 9, 13, 10, 14, 11, 15 |

If CPUs have no cache information, packages are used as LLC groups. `CPUTopology::Load` throws `std::runtime_error` if a sysfs file has an invalid format, and `PinCurrentThread` throws `std::system_error` if a thread cannot be pinned (e.g., the CPU is not allowed).

### Example of Usages

```cpp
// C++ standard libraries
#include <cstddef>
#include <iostream>
#include <thread>
#include <vector>

// our libraries
#include <dbgroup/thread/affinity.hpp>

auto
main(  //
    const int argc,
    const char *argv[])  //
    -> int
{
  using ::dbgroup::thread::AffinityPolicy;
  using ::dbgroup::thread::CPUTopology;
  using ::dbgroup::thread::PinCurrentThread;

  constexpr size_t kThreadNum = 8;

  const auto &placement = CPUTopology::Load().GetPlacement(AffinityPolicy::kCompact);
  std::vector<std::thread> threads{};
  for (size_t i = 0; i < kThreadNum; ++i) {
    threads.emplace_back([&, i] {
      if (!placement.empty()) {
        PinCurrentThread(placement[i % placement.size()]);
      }
      // ... run a workload ...
    });
  }
  for (auto &t : threads) {
    t.join();
  }

  for (const auto id : placement) {
    std::cout << id << " ";
  }
  std::cout << "\n";

  return 0;
}
```
