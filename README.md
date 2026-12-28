# C++ Utility Library

[![Ubuntu 26.04](https://github.com/dbgroup-nagoya-u/cpp-utility/actions/workflows/ubuntu_26.yaml/badge.svg?branch=main)](https://github.com/dbgroup-nagoya-u/cpp-utility/actions/workflows/ubuntu_26.yaml?query=branch%3Amain) [![Ubuntu 24.04](https://github.com/dbgroup-nagoya-u/cpp-utility/actions/workflows/ubuntu_24.yaml/badge.svg?branch=main)](https://github.com/dbgroup-nagoya-u/cpp-utility/actions/workflows/ubuntu_24.yaml?query=branch%3Amain) [![Ubuntu 22.04](https://github.com/dbgroup-nagoya-u/cpp-utility/actions/workflows/ubuntu_22.yaml/badge.svg?branch=main)](https://github.com/dbgroup-nagoya-u/cpp-utility/actions/workflows/ubuntu_22.yaml?query=branch%3Amain) [![macOS](https://github.com/dbgroup-nagoya-u/cpp-utility/actions/workflows/mac.yaml/badge.svg?branch=main)](https://github.com/dbgroup-nagoya-u/cpp-utility/actions/workflows/mac.yaml?query=branch%3Amain)

- [Build](#build)
    - [Prerequisites](#prerequisites)
    - [Build Options](#build-options)
    - [Build and Run Unit Tests](#build-and-run-unit-tests)
- [Usage](#usage)
    - [Linking by CMake](#linking-by-cmake)
    - [Example Usage](#example-usage)
- [Acknowledgments](#acknowledgments)

## Build

### Prerequisites

```bash
sudo apt update && sudo apt install -y \
  build-essential \
  cmake
```

### Build Options

- `DBGROUP_WORD_SIZE`: The expected word size in bytes (default `8`).
- `DBGROUP_CACHE_LINE_SIZE`: The expected cache line size in bytes (default `64`).
- `DBGROUP_VIRTUAL_PAGE_SIZE`: The expected page size of virtual memory in bytes (default `4096`).
- `DBGROUP_MAX_THREAD_NUM`: The maximum number of worker threads (defaults to the number of logical cores x2, but at least 32). The capacity of thread IDs (i.e., the upper limit of `IDManager::SetMaxThreadNum`) is `DBGROUP_VIRTUAL_PAGE_SIZE`, and it is enlarged to a multiple of `DBGROUP_VIRTUAL_PAGE_SIZE` if this value exceeds it.
- `CPP_UTILITY_SPINLOCK_RETRY_NUM`: The number of spinlock retries (default `10`).
- `CPP_UTILITY_BACKOFF_TIME`: A back-off time interval in microseconds (default `10`).

#### Parameters for Unit Testing

- `CPP_UTILITY_BUILD_TESTS`: Build unit tests if `ON` (default `OFF`).
- `DBGROUP_TEST_THREAD_NUM`: The number of threads to run unit tests (default `2`).
- `DBGROUP_TEST_RANDOM_SEED`: A fixed seed value to reproduce the results of unit tests (default `0`).
- `CPP_UTILITY_TEST_SANITIZER`: Sanitizers for unit tests and their dependencies (default `none`).
    - `thread`: use ThreadSanitizer.
    - `address`: use AddressSanitizer and UndefinedBehaviorSanitizer.

### Build and Run Unit Tests

```bash
cmake -S . -B build/release \
  -DCMAKE_BUILD_TYPE=Release \
  -DCPP_UTILITY_BUILD_TESTS=ON
cmake --build build/release --parallel
ctest --test-dir build/release
```

## Usage

### Linking by CMake

Add this library to your build in `CMakeLists.txt`.

```cmake
FetchContent_Declare(
    cpp-utility
    GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/cpp-utility.git"
    GIT_TAG "<commit_tag_you_want_to_use>"
)
FetchContent_MakeAvailable(cpp-utility)

add_executable(
    <target_bin_name>
    [<source> ...]
)
target_link_libraries(<target_bin_name> PRIVATE
    dbgroup::cpp_utility
)
```

### Example Usage

The design summaries and examples of the developed classes are located in `design_doc`.

## Acknowledgments

This work is based on results from project JPNP16007 commissioned by the New Energy and Industrial Technology Development Organization (NEDO), and it was supported partially by KAKENHI (JP16H01722, JP20K19804, JP21H03555, JP22H03594, and JP25K21206).

We used Claude, a generative AI model developed by Anthropic, to assist with development tasks such as debugging.
