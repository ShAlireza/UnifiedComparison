#include <cstdlib>
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <vector>

#include <cuda_runtime.h>

#include <cooperative_groups.h>
#include <cooperative_groups/reduce.h>
#include <cuda_runtime_api.h>
#include <nvml.h>

#include "groupby.cuh"

namespace cg = cooperative_groups;

#define CHECK_ERROR(err)                                                       \
  if (err != cudaSuccess) {                                                    \
    printf("CUDA error: %s, line %d\n", cudaGetErrorString(err), __LINE__);    \
    exit(1);                                                                   \
  }

// #define LOCAL_HASHTABLE_SIZE 6144
#define LOCAL_HASHTABLE_SIZE 6000
#define LOCAL_N 2048
#define LOCAL_MASK 2 * LOCAL_N - 2

#define GLOBAL_HASHTABLE_SIZE 4000000
#define GLOBAL_N 4194304
#define GLOBAL_MASK 2 * GLOBAL_N - 2

// #define HASHTABLE_EMPTY 0xffffffff
#define HASHTABLE_EMPTY -1

// #define kEmpty 0

typedef struct {
  int key;
  int value;
} KeyValue;

// 32 bit Murmur3 hash
__device__ uint hash(uint k) {
  k ^= k >> 16;
  k *= 0x85ebca6b;
  k ^= k >> 13;
  k *= 0xc2b2ae35;
  k ^= k >> 16;
  return k & (LOCAL_HASHTABLE_SIZE - 1);
}

__device__ int first_slot(long key, uint mask) {
  long h = key * 0x9E3779B9;
  return ((int)(h ^ (h >> 32))) & mask;
}

__device__ int next_slot(int pos, uint mask) { return (pos + 2) & mask; }

__device__ void insert(KeyValue *hashTable, int hashtable_size, int key,
                       int value) {
  // int pos = first_slot(key, LOCAL_MASK);
  // int i = 0;
  // hashTable[0].key = key;
  // hashTable[0].value = value;
  // while (i < LOCAL_HASHTABLE_SIZE) {
  //   int prev = atomicCAS(&hashTable[pos].key, HASHTABLE_EMPTY, key);
  //   if (prev == HASHTABLE_EMPTY) {
  //     hashTable[pos].key = key;
  //     hashTable[pos].value = value;
  //     return;
  //   }
  //   if (prev == key) {
  //     atomicAdd(&hashTable[pos].value, value);
  //     return;
  //   }
  //
  //   pos = next_slot(pos, mask);
  //   i++;
  // }

  uint slot = hash(key);

  while (1) {
    int prev = atomicCAS(&hashTable[slot].key, HASHTABLE_EMPTY, key);
    if (prev == HASHTABLE_EMPTY) {
      // printf("Inserting key: %d, value: %d\n", key, value);
      hashTable[slot].key = key;
      hashTable[slot].value = value;
      return;
    }
    if (prev == key) {
      // printf("Incrementing key: %d, value: %d\n", key, value);
      atomicAdd(&hashTable[slot].value, value);
      return;
    }
    // slot = (slot + 1) & (hashtable_size - 1);
    slot = (slot + 1) % (hashtable_size);
  }
}

__device__ void groupby_block(KeyValue *sdata, KeyValue *results,
                              int supplier_key) {
  // cg::thread_block_tile<32> tile32 = cg::tiled_partition<32>(cta);

  // sdata[tid] = cg::reduce(tile32, sdata[tid], cg::plus<long>());
  // int row = sdata[tid];
  // cg::sync(cta);
  insert(sdata, LOCAL_HASHTABLE_SIZE, supplier_key, 1);
  __syncthreads();

  if (threadIdx.x == 0) {
    for (int i = 0; i < LOCAL_HASHTABLE_SIZE; i++) {
      if (sdata[i].key != HASHTABLE_EMPTY) {
        insert(results, GLOBAL_HASHTABLE_SIZE, sdata[i].key, sdata[i].value);
      }
    }
  }
  // __syncthreads();
}

extern "C" __global__ void groupby(const int *g_idata, int *g_odata, long n) {
  // cg::thread_block block = cg::this_thread_block();
  // cg::grid_group grid = cg::this_grid();
  // int work_per_thread = n / grid.size() + 1;
  int thread_rank = blockIdx.x * blockDim.x + threadIdx.x;

  extern KeyValue __shared__ sdata[];
  // init sdata to -1
  for (int i = threadIdx.x; i < LOCAL_HASHTABLE_SIZE; i += blockDim.x) {
    sdata[i].key = HASHTABLE_EMPTY;
    // sdata[i].value = HASHTABLE_EMPTY;
  }
  __syncthreads();
  // cg::sync(block);

  // if (thread_rank < n) {
  int supplier_key = g_idata[thread_rank];

  groupby_block((KeyValue *)sdata, (KeyValue *)g_odata, supplier_key);
  // }
}

void call_groupby(long size, int threads, int numBlocks, int *d_idata,
                  int *d_odata) {
  int smemSize = LOCAL_HASHTABLE_SIZE * (sizeof(int) + sizeof(int));
  // printf("Shared Memory Size: %d\n", smemSize);
  void *kernelArgs[] = {
      (void *)&d_idata,
      (void *)&d_odata,
      (void *)&size,
  };

  dim3 dimBlock(threads, 1, 1);
  dim3 dimGrid(numBlocks, 1, 1);

  // cudaLaunchCooperativeKernel((void *)groupby, dimGrid, dimBlock, kernelArgs,
  //                             smemSize, NULL);
  groupby<<<dimGrid, dimBlock, smemSize>>>(d_idata, d_odata, size);
  cudaDeviceSynchronize();
  // cudaError_t error = cudaGetLastError();
  // if (error != cudaSuccess)
  //   printf("CUDA error %s:%d: '%s'\n", __FILE__, __LINE__,
  //          cudaGetErrorString(error));
}

bool runTest(int argc, char **argv, int device);

int main(int argc, char **argv) {
  cudaDeviceProp deviceProp = {0};
  int dev = 0;

  CHECK_ERROR(cudaGetDeviceProperties(&deviceProp, dev));

  if (!deviceProp.cooperativeLaunch) {
    printf("\nSelected GPU (%d) does not support Cooperative Kernel Launch, "
           "Waiving the run\n",
           dev);
    exit(EXIT_FAILURE);
  }

  runTest(argc, argv, dev);

  return 0;
}

long reduceCPU(int *data, long size) {
  long sum = 0;

  for (long i = 0; i < size; i++) {
    sum += data[i];
  }

  return sum;
}

void getNumBlocksAndThreads(long n, int maxBlocks, int maxThreads, int &blocks,
                            int &threads) {
  if (n == 1) {
    threads = 1;
    blocks = 1;
  } else {
    CHECK_ERROR(cudaOccupancyMaxPotentialBlockSize(&blocks, &threads, groupby));
  }

  if (maxBlocks < blocks) {
    blocks = maxBlocks;
  }
}

int *benchmark_groupby(long n, int numThreads, int numBlocks, int maxThreads,
                       int maxBlocks, int testIterations, int *h_odata,
                       int *d_idata, int *d_odata, int *total_time,
                       unsigned int *total_power,
                       unsigned long long *total_energy) {
  cudaError_t error;

  nvmlInit();
  nvmlDevice_t device;
  nvmlDeviceGetHandleByIndex(0, &device);

  printf("\nLaunching %s kernel\n",
         "SinglePass Multi Block Cooperative Groups");

  int timer = 0;
  unsigned long long energy = 0;
  unsigned int power = 0;
  for (int i = 0; i < testIterations; ++i) {
    unsigned long long energy_start, energy_end;
    unsigned int power_start, power_end;

    nvmlDeviceGetTotalEnergyConsumption(device, &energy_start);
    nvmlDeviceGetPowerUsage(device, &power_start);
    auto start = std::chrono::high_resolution_clock::now();
    call_groupby(n, numThreads, numBlocks, d_idata, d_odata);
    cudaDeviceSynchronize();
    auto end = std::chrono::high_resolution_clock::now();
    nvmlDeviceGetTotalEnergyConsumption(device, &energy_end);
    nvmlDeviceGetPowerUsage(device, &power_end);

    timer += std::chrono::duration_cast<std::chrono::nanoseconds>(end - start)
                 .count();
    energy += energy_end - energy_start;
    power += power_end - power_start;
  }

  // copy final hash table from device to host
  // printf("Copying final hash table from device to host\n");
  // CHECK_ERROR(cudaMemcpy((void *)h_odata, d_odata,
  //                        GLOBAL_HASHTABLE_SIZE * sizeof(int) * 2,
  //                        cudaMemcpyDeviceToHost));

  *total_time = timer;
  *total_power = power;
  *total_energy = energy;

  return h_odata;
}

bool runTest(int argc, char **argv, int device) {
  long size;
  long bytes;

  // Set the device to be used
  cudaDeviceProp prop = {0};
  CHECK_ERROR(cudaSetDevice(device));
  CHECK_ERROR(cudaGetDeviceProperties(&prop, device));

  std::vector<int> suppKeys = getSuppKeys(argv[1]);

  // std::cout << "Padding to power of 2" << std::endl;
  // padToPowerOf2(suppKeys);
  // std::cout << "Done padding" << std::endl;

  size = (long)suppKeys.size();
  bytes = (long)suppKeys.size() * (long)sizeof(int);
  printf("%ld elements\n", size);
  printf("%ld bytes\n", bytes);

  int *h_idata = (int *)malloc(bytes);

  for (long i = 0; i < size; i++) {
    h_idata[i] = suppKeys[i];
  }

  // Determine the launch configuration (threads, blocks)
  int maxThreads = 0;
  int maxBlocks = 0;

  maxThreads = prop.maxThreadsPerBlock;

  maxBlocks = prop.multiProcessorCount *
              (prop.maxThreadsPerMultiProcessor / prop.maxThreadsPerBlock);

  int numBlocks = 0;
  int numThreads = 0;
  getNumBlocksAndThreads(size, maxBlocks, maxThreads, numBlocks, numThreads);

  // We calculate the occupancy to know how many block can actually fit on the
  // GPU
  int numBlocksPerSm = 0;
  CHECK_ERROR(cudaOccupancyMaxActiveBlocksPerMultiprocessor(
      &numBlocksPerSm, groupby, numThreads,
      LOCAL_HASHTABLE_SIZE * (sizeof(int) + sizeof(int))));

  int numSms = prop.multiProcessorCount;

  if (numBlocks > numBlocksPerSm * numSms) {
    numBlocks = numBlocksPerSm * numSms;
  }

  numThreads = maxThreads;
  numBlocks = (size + numThreads - 1) / numThreads;

  printf("numThreads: %d\n", numThreads);
  printf("numBlocks: %d\n", numBlocks);
  printf("Threads x Blocks: %ld\n", (long)numThreads * numBlocks);

  // allocate mem for the result on host side
  int *h_odata = (int *)malloc(GLOBAL_HASHTABLE_SIZE * sizeof(int) * 2);

  // allocate device memory and data
  int *d_idata = NULL;
  int *d_odata = NULL;

  CHECK_ERROR(cudaMalloc((void **)&d_idata, bytes));
  CHECK_ERROR(
      cudaMalloc((void **)&d_odata, GLOBAL_HASHTABLE_SIZE * sizeof(int) * 2));
  CHECK_ERROR(cudaMemset(d_odata, HASHTABLE_EMPTY,
                         GLOBAL_HASHTABLE_SIZE * sizeof(int) * 2));

  // copy data directly to device memory
  auto start = std::chrono::high_resolution_clock::now();
  CHECK_ERROR(cudaMemcpy(d_idata, h_idata, bytes, cudaMemcpyHostToDevice));
  auto end = std::chrono::high_resolution_clock::now();

  int transfer_time =
      std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();

  int testIterations = 5;

  int *gpu_result;
  int total_time;
  unsigned long long energy;
  unsigned int power;

  gpu_result = benchmark_groupby(size, numThreads, numBlocks, maxThreads,
                                 maxBlocks, testIterations, h_odata, d_idata,
                                 d_odata, &total_time, &power, &energy);

  // printf("Results:\n");
  // int total_count = 0;
  // for (int i = 0; i < GLOBAL_HASHTABLE_SIZE; i += 2) {
  //   if (gpu_result[i] != -1 && gpu_result[i] != 0) {
  //     // printf("Key: %d, Value: %d\n", gpu_result[i], gpu_result[i + 1]);
  //     total_count += gpu_result[i + 1];
  //   }
  // }
  // printf("Total count from groupby: %d\n", total_count);
  //
  float reduceTime = total_time / (float)testIterations;
  float data_size_GB = (float)size * sizeof(int) / (1024 * 1024 * 1024);
  // printf("Transfer time: %d ns\n", transfer_time);
  printf("Average time: %f ns\n", reduceTime);
  printf("Average power: %f mW\n", power / (float)testIterations);
  printf("Average energy: %f mJ\n", energy / (float)testIterations);
  // printf("Bandwidth:    %f GB/s\n\n",
  //        (size * sizeof(int)) / (reduceTime * 1.0e6));
  // printf("Bandwidth (GB/s): %f\n",
  //        data_size_GB * 1000 * 1000 * 1000 / reduceTime);

  // compute reference solution
  // long cpu_result = reduceCPU(h_idata, size);
  // printf("GPU result = %ld\n", gpu_result);
  // printf("CPU result = %ld\n", cpu_result);

  // double threshold = 1e-8 * size;
  // double diff = abs(gpu_result - cpu_result);
  // bTestPassed = (diff < threshold);

  free(h_idata);
  free(h_odata);
  cudaFree(d_idata);
  cudaFree(d_odata);

  return true;
}
