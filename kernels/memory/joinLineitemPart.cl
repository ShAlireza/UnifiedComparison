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

__kernel void hashtable_insert_part(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global uchar* part, __global int *numkvs, __global int *mask) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {
        int partRowSize = 4;
        int partStartingPoint = threadid * partRowSize + 24;
        int key = *((__global int *)(part + partStartingPoint + 0));

        int pos = first_slot((long)key, mask[0 + 6]);

        while (1) {
          int prev = atomic_cmpxchg(&hashtable[pos / 2 + 3].key, kEmpty, key);

          if (prev == kEmpty || prev == key) {
            hashtable[pos / 2 + 3].value = 1;
            return;
          }

          pos = next_slot(pos, mask[0 + 6]);
        }

    }

}

__kernel void hashtable_join_lineitemPart(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global uchar* lineitem, __global int *numkvs, __global uchar *result, __global uint *mask) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {
        int lineitemRowSize = 4 * 6;
        int lineitemStartingPoint = threadid * lineitemRowSize + 24;
        int key = *((__global int *)(lineitem + lineitemStartingPoint + 4));

        int pos = first_slot((long) key, mask[0 + 6]);

        while (1) {
            if (hashtable[pos / 2 + 3].key == key) {
                result[threadid + 24] = 1;
                return;
            }
            if (hashtable[pos / 2 + 3].key == kEmpty) {
                return;
            }
            pos = next_slot(pos, mask[0 + 6]);
        }
    }
}