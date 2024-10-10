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

// __kernel void hashtable_insert_partsupp(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global uchar* partsupp, __global int *numkvs, __global int *mask) {
//     int threadid = get_global_id(0);
//     if (threadid < numkvs[0 + 6]) {
//         int partsuppRowSize = 4 * 3;
//         int partsuppStartingPoint = threadid * partsuppRowSize + 24;
//
//         int pos = first_slot((long)key, mask[0 + 6]);
//
//         while (1) {
//           int prev = atomic_cmpxchg(&hashtable[pos / 2 + 3].key, kEmpty, key);
//
//
//           if (prev == kEmpty || prev == key) {
//             hashtable[pos / 2 + 3].value = value;
//             return;
//           }
//
//           pos = next_slot(pos, mask[0 + 6]);
//         }
//
//     }
// }
//
// // HashJoin
// __kernel void hashtable_join_lineitemOrder(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global uchar* lineitem, __global int *numkvs, __global int *result, __global int *mask) {
//     int threadid = get_global_id(0);
//     if (threadid < numkvs[0 + 6]) {
//         int lineitemRowSize = 4 * 6;
//         int lineitemStartingPoint = threadid * lineitemRowSize + 24;
//         int key = *((__global int *)(lineitem + lineitemStartingPoint + 0));
//
//         int pos = first_slot((long) key, mask[0 + 6]);
//
//         while (1) {
//             if (hashtable[pos / 2 + 3].key == key) {
//                 result[threadid + 6] = hashtable[pos / 2 + 3].value;
//                 return;
//             }
//             if (hashtable[pos / 2 + 3].key == kEmpty) {
//                 return;
//             }
//             pos = next_slot(pos, mask[0 + 6]);
//         }
//     }
// }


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