#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void aggregation(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *lineitem, __global long *result)
{

  int index = get_global_id(0);
  int rowSize = 4 * 7;

  int startingPoint = index * rowSize + 24;
  
  int shipdate = *((__global int *)(lineitem + startingPoint + 6 * 4));

  if (shipdate <= 10561 - 90) {

    int quantity = *((__global int *)(lineitem + startingPoint + 0 * 4));
    float extendedprice = *((__global float *)(lineitem + startingPoint + 1 * 4));
    float discount = *((__global float *)(lineitem + startingPoint + 2 * 4));
    float tax = *((__global float *)(lineitem + startingPoint + 3 * 4));
    int returnflag = *((__global int *)(lineitem + startingPoint + 4 * 4));
    int linestatus = *((__global int *)(lineitem + startingPoint + 5 * 4));

    int resultIndex = 10 * returnflag + 5 * linestatus + 3;
    
    atom_add(result + resultIndex + 0, quantity);
    atom_add(result + resultIndex + 1, (long)extendedprice);
    atom_add(result + resultIndex + 2, (long)(extendedprice * (1 - discount)));
    atom_add(result + resultIndex + 3, (long)(extendedprice * (1 - discount) * (1 + tax)));
    atom_add(result + resultIndex + 4, 1);
  }

    return;
}


