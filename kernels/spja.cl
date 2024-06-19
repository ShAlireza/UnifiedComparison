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
__kernel void q3(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *customer, __global int *customerStartingEnding, __global uchar *orders, __global int *ordersStartingEnding, __global uchar *lineitem, __global int *lineitemStartingEnding, __global int *results)
{
  int ordersFieldsCount = 2;
  int customerFieldsCount = 2;
  int lineitemFieldsCount = 1;

  int ordersIndex = get_global_id(0) * ordersFieldsCount * 2 + 6;
  int customerIndex = get_global_id(1) * customerFieldsCount * 2 + 6;
  int lineitemIndex = get_global_id(2) * lineitemFieldsCount * 2 + 6;

  int customerSixthFieldStart = customerStartingEnding[customerIndex + 1 * 2];
  int customerSixthFieldEnd = customerStartingEnding[customerIndex + 1 * 2 + 1];

  int customerZeroFieldStart = customerStartingEnding[customerIndex + 0 * 2];
  int customerZeroFieldEnd = customerStartingEnding[customerIndex + 0 * 2 + 1];

  int ordersZeroFieldStart = ordersStartingEnding[ordersIndex + 0 * 2];
  int ordersZeroFieldEnd = ordersStartingEnding[ordersIndex + 0 * 2 + 1];

  int ordersFirstFieldStart = ordersStartingEnding[ordersIndex + 1 * 2];
  int ordersFirstFieldEnd = ordersStartingEnding[ordersIndex + 1 * 2 + 1];

  int lineitemZeroFieldStart = lineitemStartingEnding[lineitemIndex + 0 * 2];
  int lineitemZeroFieldEnd = lineitemStartingEnding[lineitemIndex + 0 * 2 + 1];

  // if (stringCompare(customer, filterString, customerSixthFieldStart + 24, 8)) {
    if ((int)customer[customerZeroFieldStart + 24] == (int)orders[ordersFirstFieldStart + 24]) {
      if ((int) orders[ordersZeroFieldStart + 24] == (int)lineitem[lineitemZeroFieldStart + 24]) {
          atomic_add(results + 6, 1);
      }
    }
  // }

  return;
}
