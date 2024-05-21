#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void sum(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global long *inputs, __global long *results)
{
  int index = get_global_id(0);

  atom_add(results + 3, inputs[index + 3]);

  return;
}

__kernel void reductionSum(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global long *inputs, __global long *results)
{
  uint local_id = get_local_id(0);
  uint group_size = get_local_size(0);

  __local long local_sums[2048];

  local_sums[local_id] = inputs[get_global_id(0) + 3];

  for (uint stride = group_size/2; stride>0; stride /=2) {
      barrier(CLK_LOCAL_MEM_FENCE);
      if (local_id < stride)
        local_sums[local_id] += local_sums[local_id + stride];
  }

  barrier(CLK_GLOBAL_MEM_FENCE);

  if (local_id == 0)
    results[get_group_id(0) + 3] = local_sums[0];
}
