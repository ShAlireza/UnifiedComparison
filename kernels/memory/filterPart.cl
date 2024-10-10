#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void filterPart(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *part, __global uchar *results)
{

  int index = get_global_id(0);
  int rowSize = 4 + 55;

  int pattern_length = 5;
  int length = 55;
  const char pattern[] = "green";

  int startingPoint = index * rowSize + 24;
  
  __global uchar *name = part + startingPoint + 4;



  int found = 0;

  int p = 0;
  int q = 0;
  int m = length;

  // Preprocessing phase
  int i = 0;
  int maxS = -1;
  int j = 0;
  int maxJ = -1;

  while (i + j < pattern_length) {
    if (pattern[i + j] == pattern[j]) {
      j++;
      if (j > maxJ) {
        maxS = i;
        maxJ = j;
      }
    } else {
      if (j == 0) {
        i++;
      } else {
        i = i + j - maxJ;
        j = maxJ;
      }
    }

  }

  int mS = maxS + 1;

  // Searching phase
  while (p <= m - pattern_length) {
    while (q < pattern_length && pattern[q] == name[p + q]) {
      q++;
    }
    if (q == pattern_length) {
      found = 1;
      break;
    }
    if (q == 0) {
      p++;
    } else {
      p = p + max(q - mS, 1);
    }
    q = 0;
  }

  results[index + 24] = found;

  return;
}