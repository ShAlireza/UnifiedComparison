#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void filterPart(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *part, __global uchar *results)
{

  int index = get_global_id(0);
  int rowSize = 4 + 55;

  int pattern_length = 5;
  const char pattern[] = "green";

  int startingPoint = index * rowSize + 24;
  
  char *name = (__global char *)(lineitem + startingPoint + 4);

  int found;
  for (int i = 0; i <= 55 - pattern_length; i++) {
      found = 1;
      for (int j = 0; j < pattern_length; j++) {
          if (name[i + j] != pattern[j]) {
              found = 0;
              break;
          }
      }
      if (found) {
        break;
      }
  }

  if (found) {
    results[index + 24] = 1;
  } else {
    results[index + 24] = 0;
  }

  return;
}


#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void joinLineitemOrders(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *lineitem, __global uchar *orders, __global uchar *result)
{
    int lineitemIndex = get_global_id(0);
    int ordersIndex = get_global_id(1);

    int lineitemRowSize = 4 * 4;
    int ordersRowSize = 4 * 3;

    int lineitemStartingPoint = lineitemIndex * lineitemRowSize + 24;
    int ordersStartingPoint = ordersIndex * ordersRowSize + 24;
  
    int lineitemValue = *((__global int *)(lineitem + lineitemStartingPoint + 0));
    int orderValue = *((__global int *)(orders + ordersStartingPoint + 0));

    if (lineitemValue == orderValue) {
        result[lineitemIndex + 24] = 1;
    }

    return;
}

#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void joinCustomerOrders(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *customer, __global uchar *orders, __global uchar *result)
{
    int customerIndex = get_global_id(0);
    int ordersIndex = get_global_id(1);

    int customerRowSize = 4 * 2;
    int ordersRowSize = 4 * 3;

    int customerStartingPoint = customerIndex * customerRowSize + 24;
    int ordersStartingPoint = ordersIndex * ordersRowSize + 24;
  
    int customerValue = *((__global int *)(customer + customerStartingPoint + 0));
    int orderValue = *((__global int *)(orders + ordersStartingPoint + 4));

    if (customerValue == orderValue) {
        result[ordersIndex + 24] = 1;
    }

    return;
}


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


