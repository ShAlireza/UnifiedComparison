#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void tornadoJoin(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global int *firstKeys, __global int *secondKeys, __global int *result)
{
    int firstIndex = get_global_id(0);
    int secondIndex = get_global_id(1);

    int firstKey = firstKeys[firstIndex + 6];
    int secondKey = secondKeys[secondIndex + 6];

    if (firstKey == secondKey) {
        atomic_inc(result + 6);
    }

    return;
}
