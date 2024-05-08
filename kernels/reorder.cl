// #pragma OPENCL EXTENSION cl_khr_fp64 : enable
// #pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void reorder(
    __global long *_kernel_context, 
    __constant uchar *_constant_region, 
    __local uchar *_local_region, 
    __global int *_atomics,
    __global int *keysIn, 
    __global int *permutationIn,
    __global int *length,
    //const int length,
    __global int *histograms,
    __global int *pass,
    // cont inst pass,
    __global int *keysOut,
    __global int *permutationOut
) {
    __local int local_histograms[256 * 4];

    const int item = get_local_id(0);
    const int group = get_group_id(0);

    const SIZE size = length[0 + 6] / (_GROUPS * _ITEMS);
    const SIZE start = get_global_id(0) * size;

#if (__OPENCL_VERSION__ >= 200)
    __attribute__((opencl_unroll_hint(256)))
#endif
    for (int i = 0; i < 256; ++i) {
        local_histograms[i * _ITEMS + item] = histograms[i * _GROUPS * _ITEMS + _ITEMS * group + item + 6];
    }
    barrier(CLK_LOCAL_MEM_FENCE);

    for (SIZE i = start; i < start + size; ++i) {
        const KEY_TYPE key = keysIn[index(i, length[0 + 6]) + 6];
        const KEY_TYPE digit = ((key >> (pass[0 + 6] * _BITS)) & (256 - 1));
        const KEY_TYPE newPosition = local_histograms[digit * _ITEMS + item];

        local_histograms[digit * _ITEMS + item] = newPosition + 1;

        // WRITE TO GLOBAL (slow)
        keysOut       [index(newPosition, length[0 + 6]) + 6] = key;
#ifdef COMPUTE_PERMUTATION
        permutationOut[index(newPosition, length[0 + 6]) + 6] = permutationIn[index(i, length[0 + 6]) + 6];
#endif
        //
    }
}

