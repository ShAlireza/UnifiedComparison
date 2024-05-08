__kernel void reorder(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics,
    __global int *keysIn, 
    __global int *permutationIn,
    __global int *length,
    __global int *histograms,
    __global int *pass,
    __global int *keysOut,
    __global int *permutationOut
) {
    __local int local_histograms[256 * 4];

    const int item = get_local_id(0);
    const int group = get_group_id(0);

    const int size = length[0 + 6] / (128 * 4);
    const int start = get_global_id(0) * size;

    for (int i = 0; i < 256; ++i) {
        local_histograms[i * 4 + item] = histograms[i * 128 * 4 + 4 * group + item + 6];
    }
    barrier(CLK_LOCAL_MEM_FENCE);

    for (int i = start; i < start + size; ++i) {
        const KEY_TYPE key = keysIn[i + 6];
        const KEY_TYPE digit = ((key >> (pass[0 + 6] * 8)) & (256 - 1));
        const KEY_TYPE newPosition = local_histograms[digit * 4 + item];

        local_histograms[digit * 4 + item] = newPosition + 1;

        // WRITE TO GLOBAL (slow)
        keysOut       [newPosition + 6] = key;
        permutationOut[newPosition + 6] = permutationIn[i + 6];
    }
}

