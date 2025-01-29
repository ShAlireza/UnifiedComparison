#ifndef _REDUCE_KERNEL_H_
#define _REDUCE_KERNEL_H_

#include <cooperative_groups.h>
#include <cooperative_groups/reduce.h>
#include <fstream>
#include <iostream>
#include <sstream>
#include <stdio.h>
#include <string>
#include <vector>

namespace cg = cooperative_groups;

// Utility class used to avoid linker errors with extern
// unsized shared memory arrays with templated type
template <class T> struct SharedMemory {
  __device__ inline operator T *() {
    extern __shared__ int __smem[];
    return (T *)__smem;
  }

  __device__ inline operator const T *() const {
    extern __shared__ int __smem[];
    return (T *)__smem;
  }
};

// specialize for double to avoid unaligned memory
// access compile errors
template <> struct SharedMemory<double> {
  __device__ inline operator double *() {
    extern __shared__ double __smem_d[];
    return (double *)__smem_d;
  }

  __device__ inline operator const double *() const {
    extern __shared__ double __smem_d[];
    return (double *)__smem_d;
  }
};

template <class T>
__device__ __forceinline__ T warpReduceSum(unsigned int mask, T mySum) {
  for (int offset = warpSize / 2; offset > 0; offset /= 2) {
    mySum += __shfl_down_sync(mask, mySum, offset);
  }
  return mySum;
}

#if __CUDA_ARCH__ >= 800
// Specialize warpReduceFunc for int inputs to use __reduce_add_sync intrinsic
// when on SM 8.0 or higher
template <>
__device__ __forceinline__ int warpReduceSum<int>(unsigned int mask,
                                                  int mySum) {
  mySum = __reduce_add_sync(mask, mySum);
  return mySum;
}
#endif

/*
    Parallel sum reduction using shared memory
    - takes log(n) steps for n input elements
    - uses n threads
    - only works for power-of-2 arrays
*/

template <typename T, unsigned int blockSize, bool nIsPow2>
__global__ void reduce7(const T *__restrict__ g_idata, T *__restrict__ g_odata,
                        unsigned int n) {
  T *sdata = SharedMemory<T>();

  unsigned int tid = threadIdx.x;
  unsigned int gridSize = blockSize * gridDim.x;
  unsigned int maskLength = (blockSize & 31); // 31 = warpSize-1
  maskLength = (maskLength > 0) ? (32 - maskLength) : maskLength;
  const unsigned int mask = (0xffffffff) >> maskLength;

  T mySum = 0;

  // if (nIsPow2) {
  unsigned int i = blockIdx.x * blockSize * 2 + threadIdx.x;
  gridSize = gridSize << 1;

  while (i < n) {
    mySum += g_idata[i];
    if ((i + blockSize) < n) {
      mySum += g_idata[i + blockSize];
    }
    i += gridSize;
  }
  // } else {
  //   unsigned int i = blockIdx.x * blockSize + threadIdx.x;
  //   while (i < n) {
  //     mySum += g_idata[i];
  //     i += gridSize;
  //   }
  // }

  mySum = warpReduceSum<T>(mask, mySum);

  if ((tid % warpSize) == 0) {
    sdata[tid / warpSize] = mySum;
  }

  __syncthreads();

  const unsigned int shmem_extent =
      (blockSize / warpSize) > 0 ? (blockSize / warpSize) : 1;
  const unsigned int ballot_result = __ballot_sync(mask, tid < shmem_extent);
  if (tid < shmem_extent) {
    mySum = sdata[tid];
    mySum = warpReduceSum<T>(ballot_result, mySum);
  }

  if (tid == 0) {
    g_odata[blockIdx.x] = mySum;
  }
}

extern "C" bool isPow2(unsigned int x);

template <class T>
void reduce(int size, int threads, int blocks, T *d_idata, T *d_odata) {
  dim3 dimBlock(threads, 1, 1);
  dim3 dimGrid(blocks, 1, 1);

  int smemSize =
      (threads <= 32) ? 2 * threads * sizeof(T) : threads * sizeof(T);

  smemSize = ((threads / 32) + 1) * sizeof(T);
  switch (threads) {
  case 1024:
    reduce7<T, 1024, true>
        <<<dimGrid, dimBlock, smemSize>>>(d_idata, d_odata, size);
    break;
  case 512:
    reduce7<T, 512, true>
        <<<dimGrid, dimBlock, smemSize>>>(d_idata, d_odata, size);
    break;

  case 256:
    reduce7<T, 256, true>
        <<<dimGrid, dimBlock, smemSize>>>(d_idata, d_odata, size);
    break;

  case 128:
    reduce7<T, 128, true>
        <<<dimGrid, dimBlock, smemSize>>>(d_idata, d_odata, size);
    break;

  case 64:
    reduce7<T, 64, true>
        <<<dimGrid, dimBlock, smemSize>>>(d_idata, d_odata, size);
    break;

  case 32:
    reduce7<T, 32, true>
        <<<dimGrid, dimBlock, smemSize>>>(d_idata, d_odata, size);
    break;

  case 16:
    reduce7<T, 16, true>
        <<<dimGrid, dimBlock, smemSize>>>(d_idata, d_odata, size);
    break;

  case 8:
    reduce7<T, 8, true>
        <<<dimGrid, dimBlock, smemSize>>>(d_idata, d_odata, size);
    break;

  case 4:
    reduce7<T, 4, true>
        <<<dimGrid, dimBlock, smemSize>>>(d_idata, d_odata, size);
    break;

  case 2:
    reduce7<T, 2, true>
        <<<dimGrid, dimBlock, smemSize>>>(d_idata, d_odata, size);
    break;

  case 1:
    reduce7<T, 1, true>
        <<<dimGrid, dimBlock, smemSize>>>(d_idata, d_odata, size);
    break;
  }
}
template void reduce<int>(int size, int threads, int blocks, int *d_idata,
                          int *d_odata);

template void reduce<float>(int size, int threads, int blocks, float *d_idata,
                            float *d_odata);

template void reduce<long>(int size, int threads, int blocks, long *d_idata,
                           long *d_odata);

std::vector<long> getSuppKeys(const std::string &filename) {
  std::ifstream file(filename);
  std::string line;
  std::vector<long> suppKeys;

  if (!file.is_open()) {
    std::cerr << "Error opening file!" << std::endl;
    return suppKeys; // Return an empty vector if file cannot be opened
  }

  // Read the header line and find the index of 'suppkey'
  std::getline(file, line);
  std::stringstream headerStream(line);
  std::string column;
  std::vector<std::string> headers;
  int suppkeyIndex = -1, index = 0;

  while (std::getline(headerStream, column, '|')) {
    headers.push_back(column);
    if (column == "suppkey") {
      suppkeyIndex = index;
    }
    index++;
  }

  if (suppkeyIndex == -1) {
    std::cerr << "Column 'suppkey' not found!" << std::endl;
    return suppKeys;
  }

  while (std::getline(file, line)) {
    std::stringstream lineStream(line);
    std::string value;
    int colIndex = 0;

    while (std::getline(lineStream, value, '|')) {
      if (colIndex == suppkeyIndex) {
        suppKeys.push_back(std::stol(value)); // Convert to long and store
        break;
      }
      colIndex++;
    }
  }

  file.close();
  return suppKeys;
}

// Function to pad a vector to the next power of 2
void padToPowerOf2(std::vector<long> &vec) {
  int size = vec.size();
  int nextPowerOf2 =
      pow(2, std::ceil(std::log2(size))); // Find the next power of 2

  while (vec.size() < nextPowerOf2) {
    vec.push_back(0); // Pad with zeros
  }
}
#endif // #ifndef _REDUCE_KERNEL_H_
