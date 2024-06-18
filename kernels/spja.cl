#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void tornadoJoin(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *customer, __global uchar *orders, __global uchar *lineitem)
{
  int ordersRowSize = 24;
  int customerRowSize = 24;
  int lineitemRowSize = 24;

  int ordersIndex = get_global_id(0) * ordersRowSize + 24;
  int customerIndex = get_global_id(1) * customerRowSize + 24;
  int lineitemIndex = get_global_id(2) * lineitemRowSize + 24;

  
  

}
