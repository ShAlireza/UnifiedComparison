#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void filterPart2(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *part, __global uchar *results)
{

  int index = get_global_id(0);
  int rowSize = 4 + 55;

  int pattern_length = 5;
  const char pattern[] = "green";

  int startingPoint = index * rowSize + 24;
  
  char *name = (__global char *)(part + startingPoint + 4);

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

  results[index + 24] = found;

  return;
}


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
  
  char *name = (__global char *)(part + startingPoint + 4);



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


#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void joinLineitemOrders(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *lineitem, __global uchar *orders, __global int *result)
{
    int lineitemIndex = get_global_id(0);
    int ordersIndex = get_global_id(1);

    int lineitemRowSize = 4 * 6;
    int ordersRowSize = 4 * 2;

    int lineitemStartingPoint = lineitemIndex * lineitemRowSize + 24;
    int ordersStartingPoint = ordersIndex * ordersRowSize + 24;
  
    int lineitemValue = *((__global int *)(lineitem + lineitemStartingPoint + 0));
    int orderValue = *((__global int *)(orders + ordersStartingPoint + 0));
    int orderdate = *((__global int *)(orders + ordersStartingPoint + 4));

    if (lineitemValue == orderValue) {
        result[lineitemIndex + 6] = orderdate;
    }

    return;
}

__kernel void joinLineitemPartsupp(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *lineitem, __global uchar *partsupp, __global float *result)
{
    int lineitemIndex = get_global_id(0);
    int partsuppIndex = get_global_id(1);

    int lineitemRowSize = 4 * 6;
    int partsuppRowSize = 4 * 3;

    int lineitemStartingPoint = lineitemIndex * lineitemRowSize + 24;
    int partsuppStartingPoint = partsuppIndex * partsuppRowSize + 24;
  
    int lineitemPartkey = *((__global int *)(lineitem + lineitemStartingPoint + 4));
    int lineitemSuppkey = *((__global int *)(lineitem + lineitemStartingPoint + 2 * 4));
    int lineitemQuantity = *((__global int *)(lineitem + lineitemStartingPoint + 3 * 4));
    float lineitemExtendedprice = *((__global float *)(lineitem + lineitemStartingPoint + 4 * 4));
    float lineitemDiscount = *((__global float *)(lineitem + lineitemStartingPoint + 5 * 4));

    int partsuppPartkey = *((__global int *)(partsupp + partsuppStartingPoint + 0));
    int partsuppSuppkey = *((__global int *)(partsupp + partsuppStartingPoint + 4));
    float partsuppSupplycost = *((__global float *)(partsupp + partsuppStartingPoint + 2 * 4));

    if (lineitemPartkey == partsuppPartkey && lineitemSuppkey == partsuppSuppkey) {
        result[lineitemIndex + 6] = (lineitemExtendedprice * (1 - lineitemDiscount) - partsuppSupplycost * lineitemQuantity);
    }

    return;
}


#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void joinLineitemPart(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *lineitem, __global uchar *part, __global uchar *result)
{
    int lineitemIndex = get_global_id(0);
    int partIndex = get_global_id(1);

    int lineitemRowSize = 4 * 6;
    int partRowSize = 4;

    int lineitemStartingPoint = lineitemIndex * lineitemRowSize + 24;
    int partStartingPoint = partIndex * partRowSize + 24;
  
    int lineitemPartkey = *((__global int *)(lineitem + lineitemStartingPoint + 4));

    int partPartkey = *((__global int *)(part + partStartingPoint + 0));

    if (lineitemPartkey == partPartkey) {
        result[lineitemIndex + 24] = 1;
    }

    return;
}


#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void joinLineitemSupplier(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *lineitem, __global uchar *supplier, __global int *result)
{
    int lineitemIndex = get_global_id(0);
    int supplierIndex = get_global_id(1);

    int lineitemRowSize = 4 * 6;
    int supplierRowSize = 4 * 2;

    int lineitemStartingPoint = lineitemIndex * lineitemRowSize + 24;
    int supplierStartingPoint = supplierIndex * supplierRowSize + 24;
  
    int lineitemSuppkey = *((__global int *)(lineitem + lineitemStartingPoint + 2 * 4));

    int supplierSuppkey = *((__global int *)(supplier + supplierStartingPoint + 0));
    int supplierNationkey = *((__global int *)(supplier + supplierStartingPoint + 4));

    if (lineitemSuppkey == supplierSuppkey) {
        result[lineitemIndex + 6] = supplierNationkey;
    }

    return;
}


#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void joinSupplierNation(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *supplier, __global uchar *nation, __global int *result)
{
    int supplierIndex = get_global_id(0);
    int nationIndex = get_global_id(1);

    int supplierRowSize = 4 * 2;
    int nationRowSize = 4 * 1;

    int supplierStartingPoint = supplierIndex * supplierRowSize + 24;
    int nationStartingPoint = nationIndex * nationRowSize + 24;
  
    int supplierNationkey = *((__global int *)(supplier + supplierStartingPoint + 4));
    int nationNationkey = *((__global int *)(nation + nationStartingPoint + 0));

    if (supplierNationkey == nationNationkey) {
        result[supplierIndex + 6] = nationIndex;
    }

    return;
}


__kernel void joinLineitemPartsupp(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *lineitem, __global uchar *partsupp, __global float *result)
{
    int lineitemIndex = get_global_id(0);
    int partsuppIndex = get_global_id(1);

    int lineitemRowSize = 4 * 6;
    int partsuppRowSize = 4 * 3;

    int lineitemStartingPoint = lineitemIndex * lineitemRowSize + 24;
    int partsuppStartingPoint = partsuppIndex * partsuppRowSize + 24;
  
    int lineitemPartkey = *((__global int *)(lineitem + lineitemStartingPoint + 4));
    int lineitemSuppkey = *((__global int *)(lineitem + lineitemStartingPoint + 2 * 4));
    int lineitemQuantity = *((__global int *)(lineitem + lineitemStartingPoint + 3 * 4));
    float lineitemExtendedprice = *((__global float *)(lineitem + lineitemStartingPoint + 4 * 4));
    float lineitemDiscount = *((__global float *)(lineitem + lineitemStartingPoint + 5 * 4));

    int partsuppPartkey = *((__global int *)(partsupp + partsuppStartingPoint + 0));
    int partsuppSuppkey = *((__global int *)(partsupp + partsuppStartingPoint + 4));
    float partsuppSupplycost = *((__global float *)(partsupp + partsuppStartingPoint + 2 * 4));

    if (lineitemPartkey == partsuppPartkey && lineitemSuppkey == partsuppSuppkey) {
        result[lineitemIndex + 6] = (lineitemExtendedprice * (1 - lineitemDiscount) - partsuppSupplycost * lineitemQuantity);
    }

    return;
}


__kernel void aggregation(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global float * profit, __global long *result)
{

  int index = get_global_id(0);
  
  atom_add(result + 3, (long)(profit[index]));

  return;
}


