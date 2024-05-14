// #pragma OPENCL EXTENSION cl_khr_fp64 : enable
// #pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void scan(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global int *input, __global int *sum)
{
    int items = 16;
    __local int temp[256 * 128 * items / 256];

    const int gid2  = get_global_id(0) << 1;
    const int group = get_group_id(0);
    const int item  = get_local_id(0);
    const int n     = get_local_size(0) << 1;

    temp[2 * item]     = input[gid2 + 6];
    temp[2 * item + 1] = input[gid2 + 1 + 6];

    // parallel prefix sum (algorithm of Blelloch 1990)
    int decale = 1;
    // up sweep phase
    for (int d = n >> 1; d > 0; d >>= 1) {
        barrier(CLK_LOCAL_MEM_FENCE);
        if (item < d) {
            const int ai = decale * ((item << 1) + 1) - 1;
            const int bi = decale * ((item << 1) + 2) - 1;
            temp[bi] += temp[ai];
        }
        decale <<= 1;
    }

    // store the last element in the global sum vector
    // (maybe used in the next step for constructing the global scan)
    // clear the last element
    if (item == 0) {
        sum[group + 6] = temp[n - 1];
        temp[n - 1] = 0;
    }

    // down sweep phase
    for (int d = 1; d < n; d <<= 1) {
        decale >>= 1;
        barrier(CLK_LOCAL_MEM_FENCE);
        if (item < d) {
            const int ai = decale * ((item << 1) + 1) - 1;
            const int bi = decale * ((item << 1) + 2) - 1;
            const int t = temp[ai];
            temp[ai] = temp[bi];
            temp[bi] += t;
        }
    }
    barrier(CLK_LOCAL_MEM_FENCE);

    input[gid2 + 6]     = temp[ item << 1 ];
    input[gid2 + 1 + 6] = temp[(item << 1) + 1];

    return;
}

