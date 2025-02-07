#include <cub/cub.cuh>
#include <cuda_runtime.h>
#include <iostream>
#include <vector>
#include <chrono>

#include "groupby.cuh"

__global__ void print_output(int *d_keys_out, int *d_values_out,
                             int num_items) {
  for (int i = 0; i < num_items; i++) {
    printf("Key: %d, Sum: %d\n", d_keys_out[i], d_values_out[i]);
  }
}

int main() {
  // Input data
  std::vector<int> h_keys = getSuppKeys("lineitem.tbl");
  // int h_keys[] = {3, 1, 2, 1, 2, 3, 1};          // Grouping keys
  
  // int h_values[] = {10, 20, 30, 40, 50, 60, 70}; // Values to sum
  std::vector<int> h_values(h_keys.size(), 1); // Values to sum
  int num_items = h_keys.size();
  long total_time = 0;

  // Device memory allocation
  int *d_keys_in, *d_values_in;
  cudaMalloc(&d_keys_in, sizeof(int) * num_items);
  cudaMalloc(&d_values_in, sizeof(int) * num_items);

  cudaMemcpy(d_keys_in, h_keys.data(), sizeof(int) * num_items,
             cudaMemcpyHostToDevice);
  cudaMemcpy(d_values_in, h_values.data(), sizeof(int) * num_items,
             cudaMemcpyHostToDevice);

  // Allocate temporary storage for sorting
  void *d_temp_storage = NULL;
  size_t temp_storage_bytes = 0;

  int *d_keys_sorted, *d_values_sorted;
  cudaMalloc(&d_keys_sorted, sizeof(int) * num_items);
  cudaMalloc(&d_values_sorted, sizeof(int) * num_items);

  cudaError_t err;
  // 1. Sort keys and values
  err = cub::DeviceRadixSort::SortPairs(d_temp_storage, temp_storage_bytes,
                                        d_keys_in, d_keys_sorted, d_values_in,
                                        d_values_sorted, num_items);
  if (err != cudaSuccess) {
    std::cerr << "Error: " << cudaGetErrorString(err) << std::endl;
    return 1;
  }

  std::cout << "Temp storage bytes: " << temp_storage_bytes << std::endl;
  if (temp_storage_bytes == 0) {
    std::cerr << "Error: temp_storage_bytes is 0" << std::endl;
    return 1;
  }
  cudaMalloc(&d_temp_storage,
             temp_storage_bytes); // Allocate required temp storage
  auto start = std::chrono::high_resolution_clock::now();
  cub::DeviceRadixSort::SortPairs(d_temp_storage, temp_storage_bytes, d_keys_in,
                                  d_keys_sorted, d_values_in, d_values_sorted,
                                  num_items);
  auto end = std::chrono::high_resolution_clock::now();
  auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start);
  total_time += duration.count();

  std::cout << "Sort Time (ns): " << duration.count() << std::endl;

  cudaFree(d_temp_storage);

  // 2. Reduce by key
  int *d_unique_keys, *d_aggregated_values;
  int *d_num_unique_out;

  cudaMalloc(&d_unique_keys, sizeof(int) * num_items);
  cudaMalloc(&d_aggregated_values, sizeof(int) * num_items);
  cudaMalloc(&d_num_unique_out, sizeof(int));

  // Reset temp storage for reduce
  d_temp_storage = nullptr;
  temp_storage_bytes = 0;

  cub::DeviceReduce::ReduceByKey(d_temp_storage, temp_storage_bytes,
                                 d_keys_sorted, d_unique_keys, d_values_sorted,
                                 d_aggregated_values, d_num_unique_out,
                                 cub::Sum(), num_items);
  cudaMalloc(&d_temp_storage, temp_storage_bytes);
  start = std::chrono::high_resolution_clock::now();
  cub::DeviceReduce::ReduceByKey(d_temp_storage, temp_storage_bytes,
                                 d_keys_sorted, d_unique_keys, d_values_sorted,
                                 d_aggregated_values, d_num_unique_out,
                                 cub::Sum(), num_items);
  end = std::chrono::high_resolution_clock::now();

  duration = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start);
  total_time += duration.count();

  std::cout << "Reduce Time (ns): " << duration.count() << std::endl;

  cudaFree(d_temp_storage);

  // Get number of unique keys
  int num_unique;
  cudaMemcpy(&num_unique, d_num_unique_out, sizeof(int),
             cudaMemcpyDeviceToHost);

  // Copy back the results
  std::vector<int> h_keys_out(num_unique);
  std::vector<int> h_values_out(num_unique);

  cudaMemcpy(h_keys_out.data(), d_unique_keys, num_unique * sizeof(int),
             cudaMemcpyDeviceToHost);
  cudaMemcpy(h_values_out.data(), d_aggregated_values, num_unique * sizeof(int),
             cudaMemcpyDeviceToHost);

  // Print result
  int total_count = 0;
  for (int i = 0; i < num_unique; i++) {
    // std::cout << "Key: " << h_keys_out[i] << ", Sum: " << h_values_out[i]
    //           << std::endl;
    total_count+= h_values_out[i];
  }

  std::cout <<"Input Size: " << num_items << std::endl;
  std::cout << "Total count: " << total_count << std::endl;
  std::cout << "Total Time - Sort Included (ns): " << total_time << std::endl;

  // Cleanup
  cudaFree(d_keys_in);
  cudaFree(d_values_in);
  cudaFree(d_keys_sorted);
  cudaFree(d_values_sorted);
  cudaFree(d_unique_keys);
  cudaFree(d_aggregated_values);
  cudaFree(d_num_unique_out);

  return 0;
}
