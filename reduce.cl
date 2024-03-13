// #pragma OPENCL EXTENSION cl_khr_fp64 : enable  
// #pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable  
__kernel void reduceGroupBy(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *secondKeys, __global uchar *results)
{
  ulong ul_0, ul_1, ul_2; 
  long l_19, l_18, l_8, l_7, l_13, l_12; 
  int i_17, i_16, i_14, i_11, i_10, i_6, i_5, i_4, i_25, i_24, i_23, i_21, l_22;

  ul_0  =  (ulong) secondKeys;
  ul_1  =  (ulong) results;
  i_5  =  get_global_id(0);
  i_6  =  i_5 + 6;
  l_7  =  (long) i_6;
  l_8  =  l_7 << 2;
  ul_2  =  ul_0 + l_8;
  i_10  =  *((__global int *) ul_2);

  atomic_inc((__global int *) ul_1 + (((long)i_10 + 6)));

  return;
}  //  kernel
