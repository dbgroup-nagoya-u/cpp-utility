# `::dbgroup::random`

- [class ZipfDistribution](#class-zipfdistribution)
- [class ApproxZipfDistribution](#class-approxzipfdistribution)
    - [Example of Usages](#example-of-usages)
- [class Permutation](#class-permutation)
    - [Example of Usages](#example-of-usages-1)
- [class SplitMix64](#class-splitmix64)
    - [Example of Usages](#example-of-usages-2)
- [Key Selectors](#key-selectors)
    - [Example of Usages](#example-of-usages-3)
- [class RatioSelector](#class-ratioselector)
    - [Example of Usages](#example-of-usages-4)

## class ZipfDistribution

This class generates random values according to Zipf's law. This class can accurately simulate the Zipf distribution, but it may take some time to construct an accurate cumulative distribution function.

Note that a template `IntType` must be 32/64-bit integers, such as `size_t` and `int64_t`. The constructor throws `std::runtime_error` if the maximum value is less than the minimum one or the range covers all the 64-bit integers.

## class ApproxZipfDistribution

This class approximates the Zipf distribution in constant time and space regardless of the number of bins. We compute exact CDFs for the first 100 bins and use them for both CDF queries and random generation. For the remaining bins, we approximate the partial sum of $k^{-\alpha}$ by integrating $x^{-\alpha}$ with the midpoint rule, which also gives a closed-form inverse for random generation. In our measurements with $\alpha \in [0, 3]$ and up to $10^7$ bins, the maximum absolute error of approximate CDFs was less than $3 \times 10^{-7}$.

Note that CDFs are represented by double-precision floating-point numbers, so adjacent bins may not be distinguished when a distribution has an extremely large number of bins (e.g., $10^{12}$ or more).

Note that a template `IntType` must be 32/64-bit integers, such as `size_t` and `int64_t`, and the same exceptions as `ZipfDistribution` are thrown for invalid ranges.

### Example of Usages

```cpp
// C++ standard libraries
#include <iostream>

// our libraries
#include "dbgroup/random/zipf.hpp"

auto
main(  //
    const int argc,
    const char *argv[])  //
    -> int
{
  constexpr size_t kMin = 0;
  constexpr size_t kMax = 1000;
  constexpr double skew = 1.0;

  // create a Zipf distribution and a random number generator
  ::dbgroup::random::ApproxZipfDistribution zipf{kMin, kMax, skew};
  std::mt19937_64 rand_engine{std::random_device{}()};

  // get samples according to the Zipf distribution
  for (size_t i = 0; i < 30; ++i) {
    std::cout << zipf(rand_engine) << std::endl;
  }

  return 0;
}
```

The above example outputs thirty random values according to the Zipf distribution as follows.

```txt
45
430
2
36
2
55
11
108
201
462
42
45
100
73
0
49
10
1
0
509
0
0
90
11
32
10
36
208
6
0
```

## class Permutation

This class permutes integers in $[\mathit{min}, \mathit{max}]$ pseudo-randomly, that is, it maps each value in the range to a distinct value in the same range. This is useful for removing access locality from workloads: for example, Zipf distributions generate small values (i.e., popular ranks) frequently, so permuting them scatters popular keys over the whole key space as YCSB does.

We use the finalizer of SplitMix64, which consists of bijective steps over $[0, 2^{64})$: XOR with a right-shifted value and multiplication by an odd number. To keep its bijectivity in an arbitrary range, we apply the same steps over $[0, 2^k)$, where $k$ is the bit width of $\mathit{max} - \mathit{min}$, by masking results and scaling the shift amounts to $k$. Then, we apply cycle walking: if a result is out of the range, we mix it again until it returns to the range. Since $2^k$ is less than twice the number of values, the average number of mixing rounds is less than two. A random seed selects a permutation by XORing a key derived from the seed before mixing.

Note that a template `IntType` must be 32/64-bit integers, such as `size_t` and `int64_t`. Unlike Zipf distributions, this class can permute the whole range of `IntType`. The constructor throws `std::runtime_error` if the maximum value is less than the minimum one. This class does not have any cryptographic strength, so do not use it for security purposes.

### Example of Usages

```cpp
// C++ standard libraries
#include <iostream>
#include <random>

// our libraries
#include <dbgroup/random/permutation.hpp>
#include <dbgroup/random/zipf.hpp>

auto
main(  //
    const int argc,
    const char *argv[])  //
    -> int
{
  constexpr size_t kMin = 0;
  constexpr size_t kMax = 1000;
  constexpr double skew = 1.0;
  constexpr size_t kSeed = 0;

  // create a Zipf distribution, its permutation, and a random number generator
  ::dbgroup::random::ApproxZipfDistribution zipf{kMin, kMax, skew};
  ::dbgroup::random::Permutation perm{kMin, kMax, kSeed};
  std::mt19937_64 rand_engine{std::random_device{}()};

  // get samples whose popular values are scattered over [kMin, kMax]
  for (size_t i = 0; i < 30; ++i) {
    std::cout << perm(zipf(rand_engine)) << std::endl;
  }

  return 0;
}
```

## class SplitMix64

This class is a pseudo-random number generator based on SplitMix64 proposed by Steele et al. It has only 64-bit state and is much faster and smaller than `std::mt19937_64`. Its period is $2^{64}$, which is sufficient for generating workloads. This class satisfies `std::uniform_random_bit_generator`, so it can be used with distributions in the standard library and this library.

### Example of Usages

```cpp
// C++ standard libraries
#include <cstddef>
#include <iostream>

// our libraries
#include <dbgroup/random/splitmix64.hpp>
#include <dbgroup/random/zipf.hpp>

auto
main(  //
    const int argc,
    const char *argv[])  //
    -> int
{
  constexpr size_t kSeed = 0;

  // use the generator with a Zipf distribution
  ::dbgroup::random::SplitMix64 rand_engine{kSeed};
  ::dbgroup::random::ApproxZipfDistribution<size_t> zipf{0, 1000, 1.0};
  for (size_t i = 0; i < 10; ++i) {
    std::cout << zipf(rand_engine) << std::endl;
  }

  return 0;
}
```

## Key Selectors

Key selectors decide which records are accessed in workloads. We provide two kinds of selectors according to whether a dataset changes during benchmarking. Both kinds are thread-safe because they do not have mutable state, so threads can share a selector and use their own random number generators.

- `StaticKeySelectorClass`: selectors for static datasets (e.g., YCSB-A/B/C). The call operator `selector(g)` returns a position in $[0, \mathit{key\_num})$ of a dataset, where all the keys in the dataset have been loaded.
- `GrowingKeySelectorClass`: selectors for growing datasets (e.g., YCSB-D/E). The call operator `selector(g, count)` returns an ID in $[0, \mathit{count})$ of records ordered by their insertion, where $\mathit{count}$ is the current number of records (e.g., given by `::dbgroup::benchmark::AcknowledgedCounter`). The ID can be mapped to a key in a dataset by using `Permutation`, as inserted records are.

| Class | Static | Growing | Description |
|:--|:-:|:-:|:--|
| `UniformKeySelector` | ✓ | ✓ | Choose records uniformly. |
| `ZipfianKeySelector` | ✓ | | Choose records according to Zipf's law with locality: the $r$-th popular key is at the position $\mathit{offset} + r$ (modulo $\mathit{key\_num}$). The offset is zero by default (i.e., the head of a dataset is popular) or derived from a given seed. If a dataset is sorted, popular keys are adjacent in the key space. |
| `ScrambledZipfianKeySelector` | ✓ | ✓ | Choose records according to Zipf's law without locality: popularity ranks are scattered by `Permutation` as the scrambled Zipfian distribution in YCSB. For growing datasets, it fixes the domain to $[0, \mathit{key\_num})$ and chooses again if a chosen ID has not been inserted, so the popularity of each record does not change as a dataset grows. The average number of trials is $\mathit{key\_num} / \mathit{count}$, so set $\mathit{key\_num}$ to the maximum count reached during benchmarking. |
| `LatestKeySelector` | | ✓ | Choose recently inserted records frequently according to Zipf's law as the latest distribution in YCSB. Truncating a Zipf distribution over $[0, \mathit{max\_count})$ to $[0, \mathit{count})$ yields the Zipf distribution over $[0, \mathit{count})$, so this class gives an exact distribution for any count. |

The default skew parameter is `kDefaultKeySkew` (i.e., 1.0). All the Zipfian selectors use `ApproxZipfDistribution`, so they can be constructed in constant time and space regardless of the number of keys.

### Example of Usages

```cpp
// C++ standard libraries
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <vector>

// our libraries
#include <dbgroup/random/key_selector.hpp>
#include <dbgroup/random/permutation.hpp>
#include <dbgroup/random/splitmix64.hpp>

auto
main(  //
    const int argc,
    const char *argv[])  //
    -> int
{
  constexpr uint64_t kKeyNum = 1000;
  constexpr uint64_t kCount = 500;  // the number of currently inserted records
  const std::vector<uint64_t> dataset(kKeyNum, 0);  // a sorted dataset

  ::dbgroup::random::SplitMix64 rand_engine{0};

  // YCSB-A/B/C: choose positions in a static dataset with/without locality
  const ::dbgroup::random::ZipfianKeySelector local{kKeyNum};
  const ::dbgroup::random::ScrambledZipfianKeySelector scattered{kKeyNum};
  std::cout << dataset[local(rand_engine)] << dataset[scattered(rand_engine)] << std::endl;

  // YCSB-D: choose recently inserted records and map them to keys
  const ::dbgroup::random::LatestKeySelector latest{kKeyNum};
  const ::dbgroup::random::Permutation<uint64_t> to_pos{0, kKeyNum - 1, 1};
  std::cout << dataset[to_pos(latest(rand_engine, kCount))] << std::endl;

  return 0;
}
```

## class RatioSelector

This class selects candidates (e.g., operation types) according to given ratios. Ratios do not need to be normalized (e.g., `{50, 50}` is equivalent to `{0.5, 0.5}`), and candidates with zero ratios are never selected. The constructor throws `std::runtime_error` if a ratio is negative or not finite, or no candidates have positive ratios.

- `operator()` selects a candidate randomly by using a given random number generator. This class converts ratios into 64-bit thresholds, so it selects a candidate by comparing integers if a generator covers all the 64-bit integers (e.g., `SplitMix64` and `std::mt19937_64`).
- `SelectForThread` assigns candidates to threads deterministically according to the ratios (e.g., with ratios `{1, 3}` and four threads, thread 0 gets the first candidate and the others get the second one). This is useful for workloads where each thread executes one type of operations, such as dedicated readers and writers.
- `GetCandidates` returns the candidates with positive ratios, which is useful for checking whether a target supports all the selected operations.

This class does not have mutable state, so threads can share a selector and use their own random number generators.

### Example of Usages

```cpp
// C++ standard libraries
#include <cstddef>
#include <cstdint>
#include <iostream>

// our libraries
#include <dbgroup/random/ratio_selector.hpp>
#include <dbgroup/random/splitmix64.hpp>

enum OPType : uint8_t {
  kRead,
  kScan,
  kUpdate,
};

auto
main(  //
    const int argc,
    const char *argv[])  //
    -> int
{
  // YCSB-A-like ratios (scans are never selected)
  const ::dbgroup::random::RatioSelector<OPType> selector{
      {{kRead, 50}, {kScan, 0}, {kUpdate, 50}}};

  ::dbgroup::random::SplitMix64 rand_engine{0};
  for (size_t i = 0; i < 10; ++i) {
    std::cout << static_cast<int>(selector(rand_engine)) << " ";
  }
  std::cout << "\n";

  // assign operation types to four threads (two readers and two updaters)
  for (size_t tid = 0; tid < 4; ++tid) {
    std::cout << static_cast<int>(selector.SelectForThread(tid, 4)) << " ";
  }
  std::cout << "\n";

  return 0;
}
```
