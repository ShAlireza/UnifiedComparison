__kernel void sum(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global long *inputs, __global long *results)
{
  int index = get_global_id(0);

  atomic_add(results + 3, inputs[index + 3]);

  return;
}
