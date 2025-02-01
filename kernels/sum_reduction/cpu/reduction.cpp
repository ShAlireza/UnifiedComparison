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
#include <omp.h>
#include <vector>

#include "reduction.h"

long cpp_sum(const std::vector<int> &data) {
  auto eval = [](auto fun) {
    const auto start = std::chrono::high_resolution_clock::now();
    const auto [name, result] = fun();
    const auto end = std::chrono::high_resolution_clock::now();
    const std::chrono::duration<double, std::milli> ms = end - start;
    std::cout << std::setw(28) << std::left << name << "sum: " << result << '\t'
              << "time: " << ms.count() << "ms" << std::endl;
    return result;
  };

  return eval([&data] {
    return std::make_pair(
        "std::reduce",
        std::reduce(std::execution::par_unseq, data.begin(), data.end(), 0L));
  });
}

long openmp_sum(const std::vector<int> &data) {
  auto eval = [](auto fun) {
    const auto start = std::chrono::high_resolution_clock::now();
    const auto [name, result] = fun();
    const auto end = std::chrono::high_resolution_clock::now();
    const std::chrono::duration<double, std::milli> ms = end - start;
    std::cout << std::setw(28) << std::left << name << "sum: " << result << '\t'
              << "time: " << ms.count() << "ms" << std::endl;
    return result;
  };

  return eval([&data] {
    long sum = 0;
    int num_threads = omp_get_max_threads();
#pragma omp parallel for reduction(+ : sum) num_threads(num_threads)
    for (size_t i = 0; i < data.size(); i++) {
      sum += data[i];
    }
    return std::make_pair("OpenMP", sum);
  });
}

int main(int argc, char *argv[]) {

  std::vector<int> data = getSuppKeys(argv[1]);

  int run_cpp = std::stoi(argv[2]);

  long result;
  if (run_cpp) {
    result = cpp_sum(data);
  } else {
    result = openmp_sum(data);
  }
}
