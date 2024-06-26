#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void aggregation(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *lineitem, __global long *result)
{

  int index = get_global_id(0);
  int rowSize = 4 * 4;

  int startingPoint = index * rowSize + 24;
  
  int value = *((__global int *)(lineitem + startingPoint + 0));
  
  float extendedprice = *((__global float *)(lineitem + startingPoint + 1 * 4));
  float discount = *((__global float *)(lineitem + startingPoint + 2 * 4));

  atom_add(result + 3, (long)(extendedprice * (1 - discount)));

  return;
}


