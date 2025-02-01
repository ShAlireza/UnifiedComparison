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

  return std::reduce(std::execution::par_unseq, data.begin(), data.end(), 0L);
}

long openmp_sum(const std::vector<int> &data) {
  long sum = 0;
  int num_threads = omp_get_max_threads();
#pragma omp parallel for reduction(+ : sum) num_threads(num_threads)
  for (size_t i = 0; i < data.size(); i++) {
    sum += data[i];
  }

  return sum;
}

long seq_sum(const std::vector<int> &data) {
  return std::reduce(std::execution::seq, data.begin(), data.end(), 0L);
}

long loop_sum(const std::vector<int> &data) {
  long sum = 0;
  for (size_t i = 0; i < data.size(); i++) {
    sum += data[i];
  }
  return sum;
}

int main(int argc, char *argv[]) {
  auto eval = [](auto fun) {
    const auto start = std::chrono::high_resolution_clock::now();
    const auto [name, result] = fun();
    const auto end = std::chrono::high_resolution_clock::now();
    const std::chrono::duration<double, std::milli> ms = end - start;
    std::cout << std::setw(28) << std::left << name << "sum: " << result << '\t'
              << "time: " << ms.count() << "ms" << std::endl;
    return result;
  };

  std::vector<int> data = getSuppKeys(argv[1]);

  int run_mode = std::stoi(argv[2]);

  long result;
  if (run_mode == 0) {

    result = eval([&data]() { return std::make_pair("Cpp", cpp_sum(data)); });
  } else if (run_mode == 1) {
    result =
        eval([&data]() { return std::make_pair("OpenMP", openmp_sum(data)); });
  } else if (run_mode == 2) {
    result =
        eval([&data]() { return std::make_pair("Sequential", seq_sum(data)); });
  } else if (run_mode == 3) {
    result = eval([&data]() { return std::make_pair("Loop", loop_sum(data)); });
  }
}
