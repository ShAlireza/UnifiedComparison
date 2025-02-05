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

#include "reduction.cuh"

namespace cg = cooperative_groups;

#define CHECK_ERROR(err)                                                       \
  if (err != cudaSuccess) {                                                    \
    printf("CUDA error: %s, line %d\n", cudaGetErrorString(err), __LINE__);    \
    exit(1);                                                                   \
  }

__device__ void reduceBlock(long *sdata, const cg::thread_block &cta) {
  const unsigned int tid = cta.thread_rank();
  cg::thread_block_tile<32> tile32 = cg::tiled_partition<32>(cta);

  sdata[tid] = cg::reduce(tile32, sdata[tid], cg::plus<long>());
  cg::sync(cta);

  long beta = 0;
  if (cta.thread_rank() == 0) {
    beta = 0;
    for (int i = 0; i < blockDim.x; i += tile32.size()) {
      beta += sdata[i];
    }
    sdata[0] = beta;
  }
  cg::sync(cta);
}

extern "C" __global__ void reduceSinglePassMultiBlockCG(const int *g_idata,
                                                        long *g_odata, long n) {
  // Handle to thread block group
  cg::thread_block block = cg::this_thread_block();
  cg::grid_group grid = cg::this_grid();

  extern long __shared__ sdata[];

  sdata[block.thread_rank()] = 0;

  for (long i = grid.thread_rank(); i < n; i += grid.size()) {
    sdata[block.thread_rank()] += g_idata[i];
  }

  cg::sync(block);

  reduceBlock(sdata, block);

  if (block.thread_rank() == 0) {
    g_odata[blockIdx.x] = sdata[0];
  }

  cg::sync(grid);

  if (grid.thread_rank() == 0) {
    for (int block = 1; block < gridDim.x; block++) {
      g_odata[0] += g_odata[block];
    }
  }
}

void call_reduceSinglePassMultiBlockCG(long size, int threads, int numBlocks,
                                       int *d_idata, int *d_odata) {
  int smemSize = threads * sizeof(long);
  void *kernelArgs[] = {
      (void *)&d_idata,
      (void *)&d_odata,
      (void *)&size,
  };

  dim3 dimBlock(threads, 1, 1);
  dim3 dimGrid(numBlocks, 1, 1);

  std::cout << "Threads: " << threads << std::endl;
  std::cout << "Blocks: " << numBlocks << std::endl;

  cudaLaunchCooperativeKernel((void *)reduceSinglePassMultiBlockCG, dimGrid,
                              dimBlock, kernelArgs, smemSize, NULL);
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
    CHECK_ERROR(cudaOccupancyMaxPotentialBlockSize(
        &blocks, &threads, reduceSinglePassMultiBlockCG));
  }

  if (maxBlocks < blocks) {
    blocks = maxBlocks;
  }
}

long benchmarkReduce(long n, int numThreads, int numBlocks, int maxThreads,
                     int maxBlocks, int testIterations, int *h_odata,
                     int *d_idata, int *d_odata, int *total_time,
                     unsigned int *total_power,
                     unsigned long long *total_energy) {
  long gpu_result = 0;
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
    gpu_result = 0;
    unsigned long long energy_start, energy_end;
    unsigned int power_start, power_end;

    nvmlDeviceGetTotalEnergyConsumption(device, &energy_start);
    nvmlDeviceGetPowerUsage(device, &power_start);
    auto start = std::chrono::high_resolution_clock::now();
    call_reduceSinglePassMultiBlockCG(n, numThreads, numBlocks, d_idata,
                                      d_odata);
    cudaDeviceSynchronize();
    auto end = std::chrono::high_resolution_clock::now();
    nvmlDeviceGetTotalEnergyConsumption(device, &energy_end);
    nvmlDeviceGetPowerUsage(device, &power_end);

    timer += std::chrono::duration_cast<std::chrono::nanoseconds>(end - start)
                 .count();
    energy += energy_end - energy_start;
    power += power_end - power_start;
  }

  // copy final sum from device to host
  CHECK_ERROR(
      cudaMemcpy(&gpu_result, d_odata, sizeof(long), cudaMemcpyDeviceToHost));

  *total_time = timer;
  *total_power = power;
  *total_energy = energy;

  return gpu_result;
}

bool runTest(int argc, char **argv, int device) {
  long size;
  long bytes;

  // Set the device to be used
  cudaDeviceProp prop = {0};
  CHECK_ERROR(cudaSetDevice(device));
  CHECK_ERROR(cudaGetDeviceProperties(&prop, device));

  std::vector<int> suppKeys = getSuppKeys(argv[1]);

  std::cout << "Padding to power of 2" << std::endl;
  padToPowerOf2(suppKeys);
  std::cout << "Done padding" << std::endl;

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
      &numBlocksPerSm, reduceSinglePassMultiBlockCG, numThreads,
      numThreads * sizeof(long)));

  int numSms = prop.multiProcessorCount;

  if (numBlocks > numBlocksPerSm * numSms) {
    numBlocks = numBlocksPerSm * numSms;
  }

  printf("numThreads: %d\n", numThreads);
  printf("numBlocks: %d\n", numBlocks);

  // allocate mem for the result on host side
  int *h_odata = (int *)malloc(numBlocks * sizeof(int));

  // allocate device memory and data
  int *d_idata = NULL;
  int *d_odata = NULL;

  CHECK_ERROR(cudaMalloc((void **)&d_idata, bytes));
  CHECK_ERROR(cudaMalloc((void **)&d_odata, numBlocks * sizeof(int)));

  // copy data directly to device memory
  auto start = std::chrono::high_resolution_clock::now();
  CHECK_ERROR(cudaMemcpy(d_idata, h_idata, bytes, cudaMemcpyHostToDevice));
  CHECK_ERROR(cudaMemcpy(d_odata, h_idata, numBlocks * sizeof(int),
                         cudaMemcpyHostToDevice));
  auto end = std::chrono::high_resolution_clock::now();

  int transfer_time =
      std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();

  int testIterations = 5;

  long gpu_result = 0;
  int total_time;
  unsigned long long energy;
  unsigned int power;

  gpu_result = benchmarkReduce(size, numThreads, numBlocks, maxThreads,
                               maxBlocks, testIterations, h_odata, d_idata,
                               d_odata, &total_time, &power, &energy);

  float reduceTime = total_time / (float)testIterations;
  float data_size_GB = (float)size * sizeof(int) / (1024 * 1024 * 1024);
  printf("Transfer time: %d ns\n", transfer_time);
  printf("Average time: %f ns\n", reduceTime);
  printf("Average power: %f mW\n", power / (float)testIterations);
  printf("Average energy: %f mJ\n", energy / (float)testIterations);
  // printf("Bandwidth:    %f GB/s\n\n",
  //        (size * sizeof(int)) / (reduceTime * 1.0e6));
  printf("Bandwidth (GB/s): %f\n",
         data_size_GB * 1000 * 1000 * 1000 / reduceTime);

  // compute reference solution
  // long cpu_result = reduceCPU(h_idata, size);
  printf("GPU result = %ld\n", gpu_result);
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
