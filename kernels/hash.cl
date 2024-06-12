#define kHashTableCapacity 100000  // Example size, should be defined according to actual usage
#define n 131072
#define mask 2 * n  - 2
#define size n * 2
#define kEmpty 0xffffffff
#define SIZE_MASK 0xfffffff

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


int first_slot(long key) {
    long h = key * 0x9E3779B9;
    return ((int) (h ^ (h >> 32))) & mask;
}


int next_slot(int pos) {
    return (pos + 2) & mask;
}


ulong to_offset(ulong address) {
    return (address >> 28);
}


int to_size(ulong address) {
    return (int)(address & SIZE_MASK);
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
                return;
            }

            slot = (slot + 1) & (kHashTableCapacity-1);
        }
    }
}

__kernel void gpu_hashtable_insert_spark(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global KeyValue* kvs, __global int *numkvs) {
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


__kernel void gpu_hashtable_lookup_spark(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global KeyValue* kvs, __global int *numkvs) {
    int threadid = get_global_id(0);

    if (threadid < numkvs[0 + 6]) {
        int key = kvs[threadid + 3].key;
        int pos = first_slot((long) key);

        while(1) {
            // if (hashtable[pos / 2 + 3].value == kEmpty)
            //   break;
            if (hashtable[pos / 2 + 3].key == key) {
                kvs[threadid + 3].value = hashtable[pos / 2 + 3].value;
                return;
            }
            if (hashtable[pos / 2 + 3].key == kEmpty) {
                kvs[threadid + 3].value = kEmpty;
                return;
            }

            pos = next_slot(pos);
        }
        kvs[threadid + 3].value = kEmpty;

    }


    return;
}


// HashJoin
__kernel void gpu_hashtable_join(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global KeyValue* kvs, __global int *numkvs, __global int *result) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {
        int key = kvs[threadid + 3].key;
        uint slot = hash(key);

        while (1) {
            if (hashtable[slot + 3].key == key) {
                atomic_inc(result + 6);
                return;
            }
            if (hashtable[slot + 3].key == kEmpty) {
                return;
            }
            slot = (slot + 1) & (kHashTableCapacity - 1);
        }
    }
}


// HashJoin
__kernel void gpu_hashtable_join_spark(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global KeyValue* kvs, __global int *numkvs, __global int *result) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {
        int key = kvs[threadid + 3].key;
        uint slot = hash(key);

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

__kernel void gpu_hash_unified_join_spark(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global KeyValue* firstTable, __global KeyValue *secondTable, __global int *firstTableSize, __global int *secondTableSize, __global int *result) {
    int threadid = get_global_id(0);
    if (threadid < firstTableSize[0 + 6]) {

        int key = firstTable[threadid + 3].key;
        int value = firstTable[threadid + 3].value;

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

    barrier(CLK_GLOBAL_MEM_FENCE);

    if (threadid < secondTableSize[0 + 6]) {
        int key = secondTable[threadid + 3].key;
        uint slot = hash(key);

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

