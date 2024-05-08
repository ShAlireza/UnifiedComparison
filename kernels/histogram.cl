__kernel void histogram(
     __global long *_kernel_context, 
     __constant uchar *_constant_region, 
     __local uchar *_local_region, 
     __global int *_atomics, 
     __global int *keys,
     __global int *length,
     __global int *pass,
     __global int *global_histograms
) {
    __local int histograms[256 * 4];

    const uint group  = get_group_id (0);
    const uint item   = get_local_id (0);
    const uint i_g    = get_global_id(0);

#if (__OPENCL_VERSION__ >= 200)
    __attribute__((opencl_unroll_hint(256)))
#endif
    for (int i = 0; i < 256; ++i) { histograms[i * 4 + item] = 0; }
    barrier(CLK_LOCAL_MEM_FENCE);

    const int size = length[0 + 6] / ( 128 * 4 );
    const int start = i_g * size;

    for (int i = start; i < start + size; ++i) {
        const int key = keys[i + 6];
        const int shortKey = ((key >> (pass[0 + 6] * 8)) & (256 - 1));
        ++histograms[shortKey * 4 + item]; // (0 -> 255)
    }
    barrier(CLK_LOCAL_MEM_FENCE);

#if (__OPENCL_VERSION__ >= 200)
    __attribute__((opencl_unroll_hint(256)))
#endif
    for (int i = 0; i < 256; ++i) {
        global_histograms[i * 128 * 4 + 4 * group + item + 6] = histograms[i * 4 + item];
    }
}

