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

__kernel void aggregation(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global float * profit, __global long *result)
{

  int index = get_global_id(0);
  
  atom_add(result + 3, (long)(profit[index]));

  return;
}


