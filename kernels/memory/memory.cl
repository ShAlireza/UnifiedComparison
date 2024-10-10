// #define lineitemPartN 1024 * 1024 * 2
// #define mask 2 * n  - 2
// #define size n * 2
#define kEmpty 0xffffffff
// #define SIZE_MASK 0xfffffff

typedef struct {
    int key;
    int value;
} KeyValue;

int first_slot(long key, uint mask) {
    long h = key * 0x9E3779B9;
    return ((int) (h ^ (h >> 32))) & mask;
}


int next_slot(int pos, uint mask) {
    return (pos + 2) & mask;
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


