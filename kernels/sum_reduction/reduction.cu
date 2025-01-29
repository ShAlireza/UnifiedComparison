#include "reduction.cuh"
#include <cuda_runtime.h>

enum ReduceType { REDUCE_INT, REDUCE_FLOAT };

template <class T> bool runTest(int argc, char **argv, ReduceType datatype);

#define MAX_BLOCK_DIM_SIZE 65535
#define CHECK_ERROR(err)                                                       \
  if (err != cudaSuccess) {                                                    \
    printf("Error: %s:%d, ", __FILE__, __LINE__);                              \
    printf("code:%d, reason: %s\n", err, cudaGetErrorString(err));             \
    exit(1);                                                                   \
  }

extern "C" bool isPow2(unsigned int x) { return ((x & (x - 1)) == 0); }

const char *getReduceTypeString(const ReduceType type) {
  switch (type) {
  case REDUCE_INT:
    return "int";
  case REDUCE_FLOAT:
    return "float";
  default:
    return "unknown";
  }
}

int main(int argc, char **argv) {
  printf("%s Starting...\n\n", argv[0]);

  ReduceType datatype = REDUCE_INT;

  cudaDeviceProp deviceProp;
  int dev;
  CHECK_ERROR(cudaSetDevice(0));

  printf("Reducing array of type %s\n\n", getReduceTypeString(datatype));

  bool bResult = false;

  switch (datatype) {
  default:
  case REDUCE_INT:
    bResult = runTest<int>(argc, argv, datatype);
    break;

  case REDUCE_FLOAT:
    bResult = runTest<float>(argc, argv, datatype);
    break;
  }

  printf(bResult ? "Test passed\n" : "Test failed!\n");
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

#ifndef MIN
#define MIN(x, y) ((x < y) ? x : y)
#endif

void getNumBlocksAndThreads(int whichKernel, int n, int maxBlocks,
                            int maxThreads, int &blocks, int &threads) {
  // get device capability, to avoid block/grid size exceed the upper bound
  cudaDeviceProp prop;
  int device = 0;
  CHECK_ERROR(cudaGetDeviceProperties(&prop, device));

  threads = (n < maxThreads * 2) ? nextPow2((n + 1) / 2) : maxThreads;
  blocks = (n + (threads * 2 - 1)) / (threads * 2);

  if ((float)threads * blocks >
      (float)prop.maxGridSize[0] * prop.maxThreadsPerBlock) {
    printf("n is too large, please choose a smaller number!\n");
  }

  if (blocks > prop.maxGridSize[0]) {
    printf(
        "Grid size <%d> exceeds the device capability <%d>, set block size as "
        "%d (original %d)\n",
        blocks, prop.maxGridSize[0], threads * 2, threads);

    blocks /= 2;
    threads *= 2;
  }

  blocks = MIN(maxBlocks, blocks);
}

template <class T>
T benchmarkReduce(int n, int numThreads, int numBlocks, int maxThreads,
                  int maxBlocks, int whichKernel, int testIterations,
                  bool cpuFinalReduction, int cpuFinalThreshold, T *h_odata,
                  T *d_idata, T *d_odata, float *avg_time) {
  T gpu_result = 0;
  bool needReadBack = true;

  T *d_intermediateSums;
  CHECK_ERROR(cudaMalloc((void **)&d_intermediateSums, sizeof(T) * numBlocks));

  float total_time = 0;
  for (int i = 0; i < testIterations; ++i) {
    gpu_result = 0;

    cudaDeviceSynchronize();

    auto start = std::chrono::high_resolution_clock::now();
    // execute the kernel
    reduce<T>(n, numThreads, numBlocks, whichKernel, d_idata, d_odata);

    if (cpuFinalReduction) {
      CHECK_ERROR(cudaMemcpy(h_odata, d_odata, numBlocks * sizeof(T),
                             cudaMemcpyDeviceToHost));

      for (int i = 0; i < numBlocks; i++) {
        gpu_result += h_odata[i];
      }

      needReadBack = false;
    } else {
      int s = numBlocks;
      int kernel = whichKernel;

      while (s > cpuFinalThreshold) {
        int threads = 0, blocks = 0;
        getNumBlocksAndThreads(kernel, s, maxBlocks, maxThreads, blocks,
                               threads);
        CHECK_ERROR(cudaMemcpy(d_intermediateSums, d_odata, s * sizeof(T),
                               cudaMemcpyDeviceToDevice));
        reduce<T>(s, threads, blocks, kernel, d_intermediateSums, d_odata);

        s = (s + (threads * 2 - 1)) / (threads * 2);
      }

      if (s > 1) {
        CHECK_ERROR(cudaMemcpy(h_odata, d_odata, s * sizeof(T),
                               cudaMemcpyDeviceToHost));

        for (int i = 0; i < s; i++) {
          gpu_result += h_odata[i];
        }

        needReadBack = false;
      }
    }

    cudaDeviceSynchronize();
    auto end = std::chrono::high_resolution_clock::now();
    total_time +=
        std::chrono::duration_cast<std::chrono::milliseconds>(end - start)
            .count();
  }

  if (needReadBack) {
    CHECK_ERROR(
        cudaMemcpy(&gpu_result, d_odata, sizeof(T), cudaMemcpyDeviceToHost));
  }
  CHECK_ERROR(cudaFree(d_intermediateSums));

  *avg_time = total_time / testIterations;
  return gpu_result;
}

template <class T>
void shmoo(int minN, int maxN, int maxThreads, int maxBlocks,
           ReduceType datatype) {
  unsigned int bytes = maxN * sizeof(T);

  T *h_idata = (T *)malloc(bytes);

  for (int i = 0; i < maxN; i++) {
    if (datatype == REDUCE_INT) {
      h_idata[i] = (T)(rand() & 0xFF);
    } else {
      h_idata[i] = (rand() & 0xFF) / (T)RAND_MAX;
    }
  }

  int maxNumBlocks = MIN(maxN / maxThreads, MAX_BLOCK_DIM_SIZE);

  T *h_odata = (T *)malloc(maxNumBlocks * sizeof(T));

  T *d_idata = NULL;
  T *d_odata = NULL;

  CHECK_ERROR(cudaMalloc((void **)&d_idata, bytes));
  CHECK_ERROR(cudaMalloc((void **)&d_odata, maxNumBlocks * sizeof(T)));

  CHECK_ERROR(cudaMemcpy(d_idata, h_idata, bytes, cudaMemcpyHostToDevice));
  CHECK_ERROR(cudaMemcpy(d_odata, h_idata, maxNumBlocks * sizeof(T),
                         cudaMemcpyHostToDevice));

  // warm-up
  for (int kernel = 0; kernel < 8; kernel++) {
    reduce<T>(maxN, maxThreads, maxNumBlocks, kernel, d_idata, d_odata);
  }

  int testIterations = 5;

  // print headers
  printf("Time in milliseconds for various numbers of elements for each "
         "kernel\n\n\n");
  printf("Kernel");

  for (int i = minN; i <= maxN; i *= 2) {
    printf(", %d", i);
  }

  for (int kernel = 6; kernel < 8; kernel++) {
    printf("\n%d", kernel);

    for (int i = minN; i <= maxN; i *= 2) {
      auto start = std::chrono::high_resolution_clock::now();
      int numBlocks = 0;
      int numThreads = 0;
      getNumBlocksAndThreads(kernel, i, maxBlocks, maxThreads, numBlocks,
                             numThreads);

      float reduceTime;

      if (numBlocks <= MAX_BLOCK_DIM_SIZE) {
        benchmarkReduce(i, numThreads, numBlocks, maxThreads, maxBlocks, kernel,
                        testIterations, false, 1, h_odata, d_idata, d_odata,
                        &reduceTime);
      } else {
        reduceTime = -1.0;
      }

      printf(", %.5f", reduceTime);
    }
  }

  free(h_idata);
  free(h_odata);

  CHECK_ERROR(cudaFree(d_idata));
  CHECK_ERROR(cudaFree(d_odata));
}

template <class T> bool runTest(int argc, char **argv, ReduceType datatype) {
  int size = 1 << 24;
  int maxThreads = 256;
  int whichKernel = 7;
  int maxBlocks = 64;
  bool cpuFinalReduction = false;
  int cpuFinalThreshold = 1;
  bool runShmoo = true;

  printf("%d elements\n", size);
  printf("%d threads (max)\n", maxThreads);

  if (runShmoo) {
    shmoo<T>(1, 33554432, maxThreads, maxBlocks, datatype);
  } else {
    unsigned int bytes = size * sizeof(T);

    T *h_idata = (T *)malloc(bytes);

    for (int i = 0; i < size; i++) {
      if (datatype == REDUCE_INT) {
        h_idata[i] = (T)(rand() & 0xFF);
      } else {
        h_idata[i] = (rand() & 0xFF) / (T)RAND_MAX;
      }
    }

    int numBlocks = 0;
    int numThreads = 0;
    getNumBlocksAndThreads(whichKernel, size, maxBlocks, maxThreads, numBlocks,
                           numThreads);

    if (numBlocks == 1) {
      cpuFinalThreshold = 1;
    }

    T *h_odata = (T *)malloc(numBlocks * sizeof(T));

    printf("%d blocks\n\n", numBlocks);

    T *d_idata = NULL;
    T *d_odata = NULL;

    CHECK_ERROR(cudaMalloc((void **)&d_idata, bytes));
    CHECK_ERROR(cudaMalloc((void **)&d_odata, numBlocks * sizeof(T)));

    // copy data directly to device memory
    CHECK_ERROR(cudaMemcpy(d_idata, h_idata, bytes, cudaMemcpyHostToDevice));
    CHECK_ERROR(cudaMemcpy(d_odata, h_idata, numBlocks * sizeof(T),
                           cudaMemcpyHostToDevice));

    // warm-up
    reduce<T>(size, numThreads, numBlocks, whichKernel, d_idata, d_odata);

    int testIterations = 5;

    T gpu_result = 0;

    float avg_time;
    gpu_result = benchmarkReduce<T>(size, numThreads, numBlocks, maxThreads,
                                    maxBlocks, whichKernel, testIterations,
                                    cpuFinalReduction, cpuFinalThreshold,
                                    h_odata, d_idata, d_odata, &avg_time);
    printf(
        "Reduction, Throughput = %.4f GB/s, Time = %.5f s, Size = %u Elements, "
        "NumDevsUsed = %d, Workgroup = %u\n",
        1.0e-6 * ((double)bytes) / avg_time, avg_time, size, 1, numThreads);

    // compute reference solution
    T cpu_result = reduceCPU<T>(h_idata, size);

    int precision = 0;
    double threshold = 0;
    double diff = 0;

    if (datatype == REDUCE_INT) {
      printf("\nGPU result = %d\n", (int)gpu_result);
      printf("CPU result = %d\n\n", (int)cpu_result);
    } else if (datatype == REDUCE_FLOAT) {
      precision = 8;
      threshold = 1e-8 * size;

      printf("\nGPU result = %.*f\n", precision, (double)gpu_result);
      printf("CPU result = %.*f\n\n", precision, (double)cpu_result);

      diff = fabs((double)gpu_result - (double)cpu_result);
    }

    // cleanup
    free(h_idata);
    free(h_odata);

    CHECK_ERROR(cudaFree(d_idata));
    CHECK_ERROR(cudaFree(d_odata));

    if (datatype == REDUCE_INT) {
      return (gpu_result == cpu_result);
    } else {
      return (diff < threshold);
    }
  }

  return true;
}
