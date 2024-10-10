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

__kernel void hashtable_insert_supplier(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global KeyValue* kvs, __global int *numkvs, __global int *mask) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {

        int key = kvs[threadid + 3].key;
        int value = kvs[threadid + 3].value;

        int pos = first_slot((long)key, mask);

        while (1) {
          int prev = atomic_cmpxchg(&hashtable[pos / 2 + 3].key, kEmpty, key);


          if (prev == kEmpty || prev == key) {
            hashtable[pos / 2 + 3].value = value;
            return;
          }

          pos = next_slot(pos, mask);
        }

    }
}

// HashJoin
__kernel void hashtable_join_lineitemSupplier(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global uchar* lineitem, __global int *numkvs, __global int *result, __global int *mask) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {
        int lineitemRowSize = 4 * 6;
        int lineitemStartingPoint = threadid * lineitemRowSize + 24;
        int key = *((__global int *)(lineitem + lineitemStartingPoint + 2 * 4));

        int pos = first_slot((long) key, mask);

        while (1) {
            if (hashtable[pos / 2 + 3].key == key) {
                result[threadid + 6] = hashtable[pos / 2 + 3].value;
                return;
            }
            if (hashtable[pos / 2 + 3].key == kEmpty) {
                return;
            }
            pos = next_slot(pos, mask);
        }
    }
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