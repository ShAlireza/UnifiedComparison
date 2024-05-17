#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
#pragma OPENCL EXTENSION cl_khr_global_int32_base_atomics : enable
#pragma OPENCL EXTENSION cl_khr_global_int32_extended_atomics : enable
__kernel void sortMergeJoin(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global int *firstKeys, __global int *firstTableSize, __global int *secondKeys, __global int *secondTableSize, __global long *sumAndCount)
{
    int localItems = 40 * 1024 / 4;

    int localSize = get_local_size(0);

    int localId = get_local_id(0);
    int globalId = get_global_id(0);

    __local int localData[40 * 1024 / 4];

    int size = localItems / localSize;


    for (int i = 0; i < size; i++) {
        localData[localId * size + i] = secondKeys[globalId * size + i + 6];
    }

    for (int i = 0; i < size; i++) {
        int key = localData[localId * size + i];

        int left = 0 + 6;
        int right = firstTableSize[0 + 6] - 1 + 6;

        while (left <= right) {
            int mid = left + (right - left) / 2;
            int midKey = firstKeys[mid];

            if (midKey == key) {
                atomic_add(sumAndCount + 6, key);
                atomic_add(sumAndCount + 1 + 6, 1);
                break;
            }

            if (midKey < key) {
                left = mid + 1;
            }
            else {
                right = mid - 1;
            }
        }
    }
}
