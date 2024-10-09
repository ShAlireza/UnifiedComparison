#define n 131072
#define mask 2 * n  - 2
#define size n * 2
#define kEmpty 0xffffffff
#define SIZE_MASK 0xfffffff

typedef struct {
    int key;
    int value;
} KeyValue;

int first_slot(long key) {
    long h = key * 0x9E3779B9;
    return ((int) (h ^ (h >> 32))) & mask;
}


int next_slot(int pos) {
    return (pos + 2) & mask;
}

__kernel void hashtable_insert_spark(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global KeyValue* kvs, __global int *numkvs) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {

        int key = kvs[threadid + 3].key;
        int value = kvs[threadid + 3].value;

        int pos = first_slot((long)key);
        
        while (1) {
          int prev = atomic_cmpxchg(&hashtable[pos / 2 + 3].key, kEmpty, key);
          

          if (prev == kEmpty || prev == key) {
            hashtable[pos / 2 + 3].value = value;
            return;
          }

          pos = next_slot(pos);
        }
        
    }
}

// HashJoin
__kernel void hashtable_join_spark(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global KeyValue* kvs, __global int *numkvs, __global int *result) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {
        int key = kvs[threadid + 3].key;

        int pos = first_slot((long) key);

        while (1) {
            if (hashtable[pos / 2 + 3].key == key) {
                atomic_inc(result + 6);
                atomic_add(result + 1 + 6, key);
                return;
            }
            if (hashtable[pos / 2 + 3].key == kEmpty) {
                return;
            }
            pos = next_slot(pos);
        }
    }
}