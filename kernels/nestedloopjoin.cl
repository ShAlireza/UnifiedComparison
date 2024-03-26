#pragma OPENCL EXTENSION cl_khr_fp64 : enable  
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable  
__kernel void tornadoJoin(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *firstKeys, __global uchar *secondKeys, __global uchar *result)
{
  int i_25, i_24, i_27, i_26, i_21, i_19, i_12, i_15, i_14, i_8, i_5, i_4, i_7, i_6, i_3; 
  bool b_22; 
  ulong ul_11, ul_23, ul_2, ul_18, ul_1, ul_0; 
  long l_16, l_13, l_20, l_17, l_9, l_10; 

  // BLOCK 0
  ul_0  =  (ulong) firstKeys;
  ul_1  =  (ulong) secondKeys;
  ul_2  =  (ulong) result;
  i_3  =  get_global_size(0);
  i_4  =  get_global_size(1);
  i_5  =  get_global_id(0);
  i_6  =  get_global_id(1);
  // BLOCK 1 MERGES [0 8 ]
  i_7  =  i_6;
  for(;i_7 < 10;)
  {
    // BLOCK 2
    i_8  =  i_7 + 6;
    l_9  =  (long) i_8;
    l_10  =  l_9 << 2;
    ul_11  =  ul_0 + l_10;
    i_12  =  *((__global int *) ul_11);
    l_13  =  (long) i_12;
    // BLOCK 3 MERGES [2 7 ]
    i_14  =  i_5;
    for(;i_14 < 6001215;)
    {
      // BLOCK 4
      i_15  =  i_14 + 6;
      l_16  =  (long) i_15;
      l_17  =  l_16 << 2;
      ul_18  =  ul_1 + l_17;
      i_19  =  *((__global int *) ul_18);
      l_20  =  (long) i_19;
      i_21  =  i_3 + i_14;
      b_22  =  l_13 == l_20;
      if(b_22)
      {
        // BLOCK 5
        ul_23  =  ul_2 + 24L;
        i_24  =  *((__global int *) ul_23);
        i_25  =  i_24 + 1;
        // *((__global int *) ul_23)  =  i_25;
	atomic_inc((__global int *) ul_23);
	// atomic_add(*((__global int *) ul_23), 1);
      }  // B5
      else
      {
        // BLOCK 6
      }  // B6
      // BLOCK 7 MERGES [6 5 ]
      i_26  =  i_21;
      i_14  =  i_26;
    }  // B7
    // BLOCK 8
    i_27  =  i_4 + i_7;
    i_7  =  i_27;
  }  // B8
  // BLOCK 9
  return;
}  //  kernel
