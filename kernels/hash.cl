// Define constants equivalent to those used in CUDA code
#define kHashTableCapacity 1024  // Example size, should be defined according to actual usage
#define kEmpty 0xffffffff

typedef struct {
    long key;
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
__kernel void gpu_hashtable_insert(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global const KeyValue* kvs, __global int *numkvs) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {
        long key = kvs[threadid].key;
        int value = kvs[threadid].value;
        uint slot = hash(key);

        while (1) {
            int prev = atomic_cmpxchg(&hashtable[slot].key, kEmpty, key);
            if (prev == kEmpty || prev == key) {
                hashtable[slot].value = value;
                return;
            }

            slot = (slot + 1) & (kHashTableCapacity-1);
        }
    }
}

// Lookup keys in the hashtable, and return the values
__kernel void gpu_hashtable_lookup(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global const KeyValue* kvs, __global int *numkvs) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {
        int key = kvs[threadid].key;
        uint slot = hash(key);

        while (1) {
            if (hashtable[slot].key == key) {
                kvs[threadid].value = hashtable[slot].value;
                return;
            }
            if (hashtable[slot].key == kEmpty) {
                kvs[threadid].value = kEmpty;
                return;
            }
            slot = (slot + 1) & (kHashTableCapacity - 1);
        }
    }
}

__kernel void gpu_hashtable_delete(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global const KeyValue* kvs, __global int *numkvs) {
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

