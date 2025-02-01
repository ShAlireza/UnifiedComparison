#include <iomanip>
#if PARALLEL
#include <execution>
#define SEQ std::execution::seq,
#define PAR std::execution::par,
#else
#define SEQ
#define PAR
#endif

#include <chrono>
#include <execution>
#include <iostream>
#include <numeric>
#include <vector>

#include "reduction.h"

int main(int argc, char *argv[]) {

  auto eval = [](auto fun) {
    const auto start = std::chrono::high_resolution_clock::now();
    const auto [name, result] = fun();
    const auto end = std::chrono::high_resolution_clock::now();
    const std::chrono::duration<double, std::milli> ms = end - start;
    std::cout << std::setw(28) << std::left << name << "sum: " << result << '\t'
              << "time: " << ms.count() << "ms" << std::endl;
  };

  {
    const std::vector<int> data = getSuppKeys(argv[1]);

    eval([&data] {
      return std::make_pair(
          "std::reduce",
          std::reduce(std::execution::par, data.begin(), data.end(), 0L));
    });
  }
}
