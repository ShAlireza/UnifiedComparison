__kernel void reorder(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics,
    __global int *keysIn, 
    __global int *permutationIn,
    __global int *length,
    __global int *histograms,
    __global int *pass,
    __global int *keysOut,
    __global int *permutationOut
) {
    int items = 16;
    __local int local_histograms[256 * 16];

    const int item = get_local_id(0);
    const int group = get_group_id(0);

    const int size = length[0 + 6] / (128 * items);
    const int start = get_global_id(0) * size;

    for (int i = 0; i < 256; ++i) {
        local_histograms[i * items + item] = histograms[i * 128 * items + items * group + item + 6];
    }
    barrier(CLK_LOCAL_MEM_FENCE);

    for (int i = start; i < start + size; ++i) {
        const int key = keysIn[i + 6];
        const int digit = ((key >> (pass[0 + 6] * 8)) & (256 - 1));
        const int newPosition = local_histograms[digit * items + item];

        local_histograms[digit * items + item] = newPosition + 1;

        // Global memory
        keysOut       [newPosition + 6] = key;
        permutationOut[newPosition + 6] = permutationIn[i + 6];
    }
}

