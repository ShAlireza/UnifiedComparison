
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

#include <cuda_runtime.h>

const char *sSDKsample = "reductionMultiBlockCG";

#include <cooperative_groups.h>
#include <cooperative_groups/reduce.h>
#include <cuda_runtime_api.h>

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

__device__ void reduceBlock(double *sdata, const cg::thread_block &cta) {
  const unsigned int tid = cta.thread_rank();
  cg::thread_block_tile<32> tile32 = cg::tiled_partition<32>(cta);

  sdata[tid] = cg::reduce(tile32, sdata[tid], cg::plus<double>());
  cg::sync(cta);

  double beta = 0.0;
  if (cta.thread_rank() == 0) {
    beta = 0;
    for (int i = 0; i < blockDim.x; i += tile32.size()) {
      beta += sdata[i];
    }
    sdata[0] = beta;
  }
  cg::sync(cta);
}

extern "C" __global__ void reduceSinglePassMultiBlockCG(const float *g_idata,
                                                        float *g_odata,
                                                        unsigned int n) {
  // Handle to thread block group
  cg::thread_block block = cg::this_thread_block();
  cg::grid_group grid = cg::this_grid();

  extern double __shared__ sdata[];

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
                                       float *d_idata, float *d_odata) {
  int smemSize = threads * sizeof(double);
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

  printf("%s Starting...\n\n", sSDKsample);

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

template <class T> T reduceCPU(T *data, int size) {
  T sum = data[0];
  T c = (T)0.0;

  for (int i = 1; i < size; i++) {
    T y = data[i] - c;
    T t = sum + y;
    c = (t - sum) - y;
    sum = t;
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

float benchmarkReduce(int n, int numThreads, int numBlocks, int maxThreads,
                      int maxBlocks, int testIterations, float *h_odata,
                      float *d_idata, float *d_odata, int *total_time) {
  float gpu_result = 0;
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
      cudaMemcpy(&gpu_result, d_odata, sizeof(float), cudaMemcpyDeviceToHost));

  *total_time = timer;

  return gpu_result;
}

bool runTest(int argc, char **argv, int device) {
  int size = 1 << 25;
  bool bTestPassed = false;

  printf("%d elements\n", size);

  // Set the device to be used
  cudaDeviceProp prop = {0};
  CHECK_ERROR(cudaSetDevice(device));
  CHECK_ERROR(cudaGetDeviceProperties(&prop, device));

  // create random input data on CPU
  unsigned int bytes = size * sizeof(float);

  float *h_idata = (float *)malloc(bytes);

  for (int i = 0; i < size; i++) {
    // Keep the numbers small so we don't get truncation error in the sum
    h_idata[i] = (rand() & 0xFF) / (float)RAND_MAX;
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
      numThreads * sizeof(double)));

  int numSms = prop.multiProcessorCount;

  if (numBlocks > numBlocksPerSm * numSms) {
    numBlocks = numBlocksPerSm * numSms;
  }

  printf("numThreads: %d\n", numThreads);
  printf("numBlocks: %d\n", numBlocks);

  // allocate mem for the result on host side
  float *h_odata = (float *)malloc(numBlocks * sizeof(float));

  // allocate device memory and data
  float *d_idata = NULL;
  float *d_odata = NULL;

  CHECK_ERROR(cudaMalloc((void **)&d_idata, bytes));
  CHECK_ERROR(cudaMalloc((void **)&d_odata, numBlocks * sizeof(float)));

  // copy data directly to device memory
  CHECK_ERROR(cudaMemcpy(d_idata, h_idata, bytes, cudaMemcpyHostToDevice));
  CHECK_ERROR(cudaMemcpy(d_odata, h_idata, numBlocks * sizeof(float),
                         cudaMemcpyHostToDevice));

  int testIterations = 5;

  float gpu_result = 0;
  int total_time;

  gpu_result =
      benchmarkReduce(size, numThreads, numBlocks, maxThreads, maxBlocks,
                      testIterations, h_odata, d_idata, d_odata, &total_time);

  float reduceTime = total_time / (float)testIterations;
  printf("Average time: %f ms\n", reduceTime);
  printf("Bandwidth:    %f GB/s\n\n",
         (size * sizeof(int)) / (reduceTime * 1.0e6));

  // compute reference solution
  float cpu_result = reduceCPU<float>(h_idata, size);
  printf("GPU result = %0.12f\n", gpu_result);
  printf("CPU result = %0.12f\n", cpu_result);

  double threshold = 1e-8 * size;
  double diff = abs((double)gpu_result - (double)cpu_result);
  bTestPassed = (diff < threshold);

  free(h_idata);
  free(h_odata);
  cudaFree(d_idata);
  cudaFree(d_odata);

  return bTestPassed;
}
