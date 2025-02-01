#include <iomanip>
#include <ratio>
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
#include <fcntl.h>
#include <iostream>
#include <numeric>
#include <omp.h>
#include <sys/ioctl.h>
#include <unistd.h>
#include <vector>

#include "reduction.h"

#define MSR_RAPL_POWER_UNIT 0x606
#define MSR_PKG_ENERGY_STATUS 0x611

double read_msr(int msr_fd, int msr_reg) {
  uint64_t data;
  pread(msr_fd, &data, sizeof(data), msr_reg);
  return (double)data;
}

long cpp_sum(const std::vector<int> &data) {

  return std::reduce(std::execution::par_unseq, data.begin(), data.end(), 0L);
}

long openmp_sum(const std::vector<int> &data) {
  long sum = 0;
  int num_threads = omp_get_max_threads();
#pragma omp parallel for simd reduction(+ : sum) num_threads(num_threads)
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
  int msr_fd = open("/dev/cpu/0/msr", O_RDONLY);

  if (msr_fd < 0) {
    perror("open");
    return 1;
  }

  auto eval = [](auto fun) {
    const auto start = std::chrono::high_resolution_clock::now();
    const auto [name, result] = fun();
    const auto end = std::chrono::high_resolution_clock::now();
    const std::chrono::duration<double, std::nano> ms = end - start;
    // std::cout << std::setw(28) << std::left << name << "sum: " << result <<
    // '\t'
    //           << "time: " << ms.count() << "ms" << std::endl;
    return ms.count();
  };

  std::vector<int> data = getSuppKeys(argv[1]);

  int warmup_count = 5;
  int test_count = 100;
  float total_time = 0;
  int run_mode = std::stoi(argv[2]);
  double energy_consumption = 0;

  long result;
  if (run_mode == 0) {
    for (int i = 0; i < warmup_count; i++) {
      result = cpp_sum(data);
    }
    for (int i = 0; i < test_count; i++) {

      double energy_before = read_msr(msr_fd, MSR_PKG_ENERGY_STATUS);
      total_time +=
          eval([&data]() { return std::make_pair("CppPar", cpp_sum(data)); });
      double energy_after = read_msr(msr_fd, MSR_PKG_ENERGY_STATUS);
      energy_consumption += energy_after - energy_before;
    }
  } else if (run_mode == 1) {
    for (int i = 0; i < warmup_count; i++) {
      result = openmp_sum(data);
    }

    double energy_before = read_msr(msr_fd, MSR_PKG_ENERGY_STATUS);
    for (int i = 0; i < test_count; i++) {
      total_time += eval(
          [&data]() { return std::make_pair("OpenMP", openmp_sum(data)); });
    }
    double energy_after = read_msr(msr_fd, MSR_PKG_ENERGY_STATUS);
    energy_consumption += energy_after - energy_before;

  } else if (run_mode == 2) {
    for (int i = 0; i < warmup_count; i++) {
      result = seq_sum(data);
    }

    double energy_before = read_msr(msr_fd, MSR_PKG_ENERGY_STATUS);
    for (int i = 0; i < test_count; i++) {
      total_time +=
          eval([&data]() { return std::make_pair("CppSeq", seq_sum(data)); });
    }
    double energy_after = read_msr(msr_fd, MSR_PKG_ENERGY_STATUS);
    energy_consumption += energy_after - energy_before;

  } else if (run_mode == 3) {
    for (int i = 0; i < warmup_count; i++) {
      result = loop_sum(data);
    }

    double energy_before = read_msr(msr_fd, MSR_PKG_ENERGY_STATUS);
    for (int i = 0; i < test_count; i++) {
      total_time +=
          eval([&data]() { return std::make_pair("CppLoop", loop_sum(data)); });
    }
    double energy_after = read_msr(msr_fd, MSR_PKG_ENERGY_STATUS);
    energy_consumption += energy_after - energy_before;
  }

  std::cout << "========================================" << std::endl;
  printf("Average time: %.6fns\n", total_time / test_count);
  printf("Average energy consumption: %.6fJ\n", energy_consumption / test_count);

  return 0;
}
