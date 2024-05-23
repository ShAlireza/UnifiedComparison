#define kHashTableCapacity 100000  // Example size, should be defined according to actual usage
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

// Lookup keys in the hashtable, and return the values
__kernel void gpu_hashtable_lookup(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global KeyValue* kvs, __global int *numkvs) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {
        int key = kvs[threadid + 3].key;
        uint slot = hash(key);

        while (1) {
            if (hashtable[slot + 3].key == key) {
                kvs[threadid + 3].value = hashtable[slot + 3].value;
                return;
            }
            if (hashtable[slot + 3].key == kEmpty) {
                kvs[threadid + 3].value = kEmpty;
                return;
            }
            slot = (slot + 1) & (kHashTableCapacity - 1);
        }
    }
}

// HashJoin
__kernel void gpu_hashtable_join(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global KeyValue* kvs, __global int *numkvs, __global int *result) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {
        int key = kvs[threadid + 3].key;
        uint slot = hash(key);

        while (1) {
            if (hashtable[slot + 3].key == key) {
                // kvs[threadid + 3].value = hashtable[slot + 3].value;
                atomic_inc(result + 6);
                return;
            }
            if (hashtable[slot + 3].key == kEmpty) {
                // kvs[threadid + 3].value = kEmpty;
                return;
            }
            slot = (slot + 1) & (kHashTableCapacity - 1);
        }
    }
}

__kernel void gpu_hashtable_delete(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global KeyValue* kvs, __global int *numkvs) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {
        int key = kvs[threadid].key;
        uint slot = hash(key);

        while (1) {
            if (hashtable[slot].key == key) {
                hashtable[slot].value = kEmpty;
                return;
            }
            if (hashtable[slot].key == kEmpty) {
                return;
            }
            slot = (slot + 1) & (kHashTableCapacity - 1);
        }
    }
}

