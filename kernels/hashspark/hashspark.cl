#define kHashTableCapacity 131072  // Example size, should be defined according to actual usage
#define kEmpty 0xffffffff
#define mask (kHashTableCapacity * 2 - 2)

// spark hash
uint firstSlot(uint key) {
    long h = key * 0x9E3779B9L;
    return (int)(h ^ (h >> 32)) & mask;
}

uint nextSlot(uint pos) {
    return (pos + 2) & mask;
}

// Create a hash table. For linear probing, this is just an array of KeyValues
__kernel void gpu_hashtable_insert(__global uint* hashtable, __global const uint* kvs, uint numkvs) {
    int threadid = get_global_id(0);
    if (threadid < numkvs) {
        uint key = kvs[threadid*2];
        uint value = kvs[threadid*2+1];
        uint slot = firstSlot(key);

        while (1) {
            uint prev = atomic_cmpxchg(&hashtable[slot], kEmpty, key);
            if (prev == kEmpty || prev == key) {
                hashtable[slot+1] = value;
                return;
            }
            slot = nextSlot(slot);
        }
    }
}

// Lookup keys in the hashtable, and return the values
__kernel void gpu_hashtable_lookup(__global uint* hashtable, __global uint* kvs, uint numkvs) {
    int threadid = get_global_id(0);
    if (threadid < numkvs) {
        uint key = kvs[threadid*2];
        uint slot = firstSlot(key);

        while (1) {
            if (hashtable[slot] == key) {
                kvs[threadid*2+1]= hashtable[slot+1];
                return;
            }
            if (hashtable[slot] == kEmpty) {
                kvs[threadid*2+1] = kEmpty;
                return;
            }
            slot = nextSlot(slot);
        }
    }
}

// Delete keys in the hashtable
__kernel void gpu_hashtable_delete(__global uint* hashtable, __global const uint* kvs, uint numkvs) {
    int threadid = get_global_id(0);
    if (threadid < numkvs) {
        uint key = kvs[threadid*2];
        uint slot = firstSlot(key);

        while (1) {
            if (hashtable[slot] == key) {
                // Mark the value as deleted
                atomic_xchg(&hashtable[slot+1], kEmpty);
                return;
            }
            if (hashtable[slot] == kEmpty) {
                return;
            }
            slot = nextSlot(slot);
        }
    }
}
