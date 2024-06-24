__constant char * filterString = "BUILDING";

int stringCompare(uchar *buffer, __constant char *str, int index, int length) {

  for (int i = 0; i < length; i++) {
      if (buffer[index + i] != str[i]) {
        return 0;
        // break;
      }
      // buffer++;
      // str++;
  }
 
  return 1;

  // return *(uchar *)buffer - *(uchar *)str;
}


#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void filterLineitem(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *lineitem, __global uchar *results)
{

  int index = get_global_id(0);
  int rowSize = 4 * 2;

  int startingPoint = index * rowSize + 24;
  
  int value = *((__global int *)(lineitem + startingPoint + 4));

  if (value > 9204) {
    results[index + 24] = 1;
  } else {
    results[index + 24] = 0;
  }

  return;
}


#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void filterCustomer(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *customer, __global uchar *results)
{

  int index = get_global_id(0);
  int rowSize = 4 * 2;

  int startingPoint = index * rowSize + 24;
  
  int value = *((__global int *)(customer + startingPoint + 4));

  if (value == 0) {
    results[index + 24] = 1;
  } else {
    results[index + 24] = 0;
  }

  return;
}


#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void filterOrders(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *orders, __global uchar *results)
{

  int index = get_global_id(0);
  int rowSize = 4 * 3;

  int startingPoint = index * rowSize + 24;
  
  int value = *((__global int *)(orders + startingPoint + 2 * 4));

  if (value < 9204) {
    results[index + 24] = 1;
  } else {
    results[index + 24] = 0;
  }

  return;
}




#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void q3(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *customer, __global uchar *orders, __global uchar *lineitem, __global int *results)
{
  int ordersFieldsCount = 2;
  int customerFieldsCount = 2;
  int lineitemFieldsCount = 1;


  int customerLineitemIndex = get_global_id(0);
  int ordersIndex = get_global_id(1);




  return;
}
