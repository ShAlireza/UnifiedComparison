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
__kernel void joinLineItemOrders(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *lineitem, __global uchar *orders, __global uchar *result)
{
    int lineitemIndex = get_global_id(0);
    int ordersIndex = get_global_id(1);

    int lineitemRowSize = 4 * 2;
    int ordersRowSize = 4 * 3;

    int lineitemStartingPoint = lineitemIndex * lineitemRowSize + 24;
    int ordersStartingPoint = ordersIndex * ordersRowSize + 24;
  
    int lineitemValue = *((__global int *)(lineitem + lineitemStartingPoint + 0));
    int orderValue = *((__global int *)(orders + ordersStartingPoint + 0));

    if (lineitemValue == orderValue) {
        result[lineitemIndex + 24] = 1;
    } else {
        result[lineitemIndex + 24] = 0;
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
    } else {
        result[ordersIndex + 24] = 0;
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

  // TODO join  customer and orders
  // TODO join lineitem and orders


  return;
}
