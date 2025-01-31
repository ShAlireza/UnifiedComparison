
/*
  Parallel reduction

  This sample shows how to perform a reduction operation on an array of values
  to produce a single value in a single kernel (as opposed to two or more
  kernel calls as shown in the "reduction" CUDA Sample).  Single-pass
  reduction requires Cooperative Groups.

  Reductions are a very common computation in parallel algorithms.  Any time
  an array of values needs to be reduced to a single value using a binary
  associative operator, a reduction can be used.  Example applications include
  statistics computations such as mean and standard deviation, and image
  processing applications such as finding the total luminance of an
  image.

  This code performs sum reductions, but any associative operator such as
  min() or max() could also be used.

  It assumes the input size is a power of 2.

  COMMAND LINE ARGUMENTS

  "--n=<N>"         :Specify the number of elements to reduce (default 33554432)
  "--threads=<N>"   :Specify the number of threads per block (default 128)
  "--maxblocks=<N>" :Specify the maximum number of thread blocks to launch
 (kernel 6 only, default 64)
*/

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

#include "reduction.cuh"

namespace cg = cooperative_groups;

#define CHECK_ERROR(err)                                                       \
  if (err != cudaSuccess) {                                                    \
    printf("CUDA error: %s, line %d\n", cudaGetErrorString(err), __LINE__);    \
    exit(1);                                                                   \
  }

/*
  Parallel sum reduction using shared memory
  - takes log(n) steps for n input elements
  - uses n/2 threads
  - only works for power-of-2 arrays

  This version adds multiple elements per thread sequentially. This reduces the
  overall cost of the algorithm while keeping the work complexity O(n) and the
  step complexity O(log n).
  (Brent's Theorem optimization)

  See the CUDA SDK "reduction" sample for more information.
*/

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
                                                        long *g_odata,
                                                        unsigned int n) {
  // Handle to thread block group
  cg::thread_block block = cg::this_thread_block();
  cg::grid_group grid = cg::this_grid();

  extern long __shared__ sdata[];

  sdata[block.thread_rank()] = 0;

  for (int i = grid.thread_rank(); i < n; i += grid.size()) {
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

void call_reduceSinglePassMultiBlockCG(int size, int threads, int numBlocks,
                                       int *d_idata, int *d_odata) {
  int smemSize = threads * sizeof(long);
  void *kernelArgs[] = {
      (void *)&d_idata,
      (void *)&d_odata,
      (void *)&size,
  };

  dim3 dimBlock(threads, 1, 1);
  dim3 dimGrid(numBlocks, 1, 1);

  cudaLaunchCooperativeKernel((void *)reduceSinglePassMultiBlockCG, dimGrid,
                              dimBlock, kernelArgs, smemSize, NULL);
  cudaError_t error = cudaGetLastError();
  if (error != cudaSuccess)
    printf("CUDA error %s:%d: '%s'\n", __FILE__, __LINE__,
           cudaGetErrorString(error));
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

  bool bTestPassed = false;
  bTestPassed = runTest(argc, argv, dev);

  exit(bTestPassed ? EXIT_SUCCESS : EXIT_FAILURE);
}

long reduceCPU(int *data, int size) {
  long sum = 0;

  for (int i = 0; i < size; i++) {
    sum += data[i];
  }

  return sum;
}

unsigned int nextPow2(unsigned int x) {
  --x;
  x |= x >> 1;
  x |= x >> 2;
  x |= x >> 4;
  x |= x >> 8;
  x |= x >> 16;
  return ++x;
}

void getNumBlocksAndThreads(int n, int maxBlocks, int maxThreads, int &blocks,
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

long benchmarkReduce(int n, int numThreads, int numBlocks, int maxThreads,
                     int maxBlocks, int testIterations, int *h_odata,
                     int *d_idata, int *d_odata, int *total_time) {
  long gpu_result = 0;
  cudaError_t error;

  printf("\nLaunching %s kernel\n",
         "SinglePass Multi Block Cooperative Groups");

  int timer = 0;
  for (int i = 0; i < testIterations; ++i) {
    gpu_result = 0;
    auto start = std::chrono::high_resolution_clock::now();
    call_reduceSinglePassMultiBlockCG(n, numThreads, numBlocks, d_idata,
                                      d_odata);
    cudaDeviceSynchronize();
    auto end = std::chrono::high_resolution_clock::now();
    timer += std::chrono::duration_cast<std::chrono::nanoseconds>(end - start)
                 .count();
  }

  // copy final sum from device to host
  CHECK_ERROR(
      cudaMemcpy(&gpu_result, d_odata, sizeof(long), cudaMemcpyDeviceToHost));

  *total_time = timer;

  return gpu_result;
}

bool runTest(int argc, char **argv, int device) {
  int size = 1 << 25;
  bool bTestPassed = false;


  // Set the device to be used
  cudaDeviceProp prop = {0};
  CHECK_ERROR(cudaSetDevice(device));
  CHECK_ERROR(cudaGetDeviceProperties(&prop, device));

  // create random input data on CPU
  unsigned int bytes = size * sizeof(int);

  std::vector<int> suppKeys = getSuppKeys(argv[1]);

  padToPowerOf2(suppKeys);

  size = suppKeys.size();
  bytes = suppKeys.size() * sizeof(int);
  printf("%d elements\n", size);

  int *h_idata = (int *)malloc(bytes);

  for (int i = 0; i < size; i++) {
    // Keep the numbers small so we don't get truncation error in the sum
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
  CHECK_ERROR(cudaMemcpy(d_idata, h_idata, bytes, cudaMemcpyHostToDevice));
  CHECK_ERROR(cudaMemcpy(d_odata, h_idata, numBlocks * sizeof(int),
                         cudaMemcpyHostToDevice));

  int testIterations = 5;

  long gpu_result = 0;
  int total_time;

  gpu_result =
      benchmarkReduce(size, numThreads, numBlocks, maxThreads, maxBlocks,
                      testIterations, h_odata, d_idata, d_odata, &total_time);

  float reduceTime = total_time / (float)testIterations;
  float data_size_GB = (float)size * sizeof(int) / (1024 * 1024 * 1024);
  printf("Average time: %f ns\n", reduceTime);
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

  return bTestPassed;
}
