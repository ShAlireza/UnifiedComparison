#include <cooperative_groups.h>
#include <cstdio>
#include <cuda_runtime.h>
#include <iostream>

#define BLOCK_SIZE 256
#define SHMEM_SIZE 256 * 4

using namespace cooperative_groups;

__device__ void warp_reduce(volatile int *shmem_ptr, int tid) {
  shmem_ptr[tid] += shmem_ptr[tid + 32];
  shmem_ptr[tid] += shmem_ptr[tid + 16];
  shmem_ptr[tid] += shmem_ptr[tid + 8];
  shmem_ptr[tid] += shmem_ptr[tid + 4];
  shmem_ptr[tid] += shmem_ptr[tid + 2];
  shmem_ptr[tid] += shmem_ptr[tid + 1];
}

__global__ void sum_reduction1(int *inputs, int *outputs) {
  // Allocate shared memory
  __shared__ int partial_sum[SHMEM_SIZE];

  // Calculate thread ID
  int tid = threadIdx.x + blockIdx.x * blockDim.x;

  // Load data to shared memory and do first add of reduction
  // Vector now 2x as long as number of threads
  int i = blockIdx.x * blockDim.x * 2 + threadIdx.x;

  // Store first partial result instead of just the elements
  partial_sum[threadIdx.x] = inputs[i] + inputs[i + blockDim.x];
  __syncthreads();

  // Start at 1/2 block stride and divide by 2 each iteration
  // Stop early (call device function instead)
  for (int s = blockDim.x / 2; s > 32; s >>= 1) {
    // Each thread does work unless it is further than the stride
    if (threadIdx.x < s) {
      partial_sum[threadIdx.x] += partial_sum[threadIdx.x + s];
    }
    __syncthreads();
  }

  if (threadIdx.x < 32) {
    warp_reduce(partial_sum, threadIdx.x);
  }

  // Let the thread 0 for this block write it's result to main memory
  // Result is indexed by this block
  if (threadIdx.x == 0) {
    outputs[blockIdx.x] = partial_sum[0];
  }
}

__device__ int thread_sum(int *input, int n) {
  int sum = 0;
  int tid = blockIdx.x * blockDim.x + threadIdx.x;
  for (int i = tid; i < n / 4; i += blockDim.x * gridDim.x) {
    int4 in = ((int4 *)input)[i];
    sum += in.x + in.y + in.z + in.w;
  }

  return sum;
}

__device__ int reduce_sum(thread_group g, int *temp, int value) {
  int lane = g.thread_rank();

  // Each thread adds its partial sum[i] to sum[lane + i]
  for (int i = g.size() / 2; i > 0; i /= 2) {
    temp[lane] = value;
    // Wait for all threads to store
    g.sync();

    if (lane < i) {
      value += temp[lane + i];
    }
    // Wait for all threads to load
    g.sync();
  }
  // note: only thread 0 will return full sum
  return value;
}

__global__ void sum_reduction(int *sum, int *data, int n) {
  int my_sum = thread_sum(data, n);

  extern __shared__ int temp[];
  auto g = this_thread_block();
  int block_sum = reduce_sum(g, temp, my_sum);

  if (g.thread_rank() == 0) {
    atomicAdd(sum, block_sum);
  }
}

void initialize_vector(int *data, int n) {
  for (int i = 0; i < n; i++) {
    data[i] = 1;
  }
}

int main(int argc, char *argv[]) {
  int n = 1 << 13;
  size_t bytes = n * sizeof(int);

  int *sum;
  int *data;

  cudaMallocManaged(&sum, sizeof(int));
  cudaMallocManaged(&data, bytes);

  initialize_vector(data, n);

  int GRID_SIZE = (n + BLOCK_SIZE - 1) / BLOCK_SIZE;

  sum_reduction<<<GRID_SIZE, BLOCK_SIZE, n * sizeof(int)>>>(sum, data, n);

  cudaDeviceSynchronize();

  // Print the results
  for (int i = 0; i < n; i++) {
    if (sum[i] != n) {
      std::cout << sum[i] << " ";
    }
  }
  std::cout << std::endl;

  std::cout << "Accumulated sum: " << sum[0] << std::endl;
}
