#define kHashTableCapacity 1000  // Example size, should be defined according to actual usage
#define kEmpty 0xffffffff
// #define kEmpty 0

typedef struct {
    int key;
    int value;
} KeyValue;

// 32 bit Murmur3 hash 
uint hash(uint k) {
    k ^= k >> 16;
    k *= 0x85ebca6b;
    k ^= k >> 13;
    k *= 0xc2b2ae35;
    k ^= k >> 16;
    return k & (kHashTableCapacity-1);
}

// Create a hash table. For linear probing, this is just an array of KeyValues
__kernel void gpu_hashtable_insert(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global KeyValue* kvs, __global int *numkvs) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {
        int key = kvs[threadid + 3].key;
        int value = kvs[threadid + 3].value;
        uint slot = hash(key);

        while (1) {
            int prev = atomic_cmpxchg(&hashtable[slot + 3].key, kEmpty, key);
            if (prev == kEmpty || prev == key) {
                hashtable[slot + 3].value = value;
                // atomic_add(&hashtable[slot + 3].value, 2);
                return;
            }
            // if (prev == key) {
            //     atomic_inc(&hashtable[slot + 3].value);
            //     return;
            // }

            slot = (slot + 1) & (kHashTableCapacity-1);
        }
    }
}
