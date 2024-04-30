// #pragma OPENCL EXTENSION cl_khr_fp64 : enable
// #pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void merge(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global int *sum, __global int *histogram)
{
    const KEY_TYPE s = sum[ get_group_id(0) + 6];
    const uint gid2 = get_global_id(0) << 1;

    histogram[gid2 + 6]     += s;
    histogram[gid2 + 1 + 6] += s;
}
