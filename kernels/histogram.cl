#pragma OPENCL EXTENSION cl_khr_fp64 : enable  
#pragma OPENCL EXTENSION cl_khr_fp16 : enable  
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable  
__kernel void histogram(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *keys, __private int length, __private int pass, __global uchar *globalHistograms)
{
  long l_33, l_32, l_13, l_12; 
  ulong ul_1, ul_0, ul_14, ul_34; 
  int i_15, i_17, i_16, i_19, i_18, i_21, i_20, i_23, i_22, i_25, i_24, i_27, i_26, i_29, i_28, i_31, i_30, i_35, i_3, i_5, i_4, i_7, i_6, i_9, i_8, i_11, i_10; 

  // BLOCK 0
  ul_0  =  (ulong) keys;
  ul_1  =  (ulong) globalHistograms;
  __local int adi_2[1024];
  i_3  =  get_local_id(0);
  // BLOCK 1 MERGES [0 2 ]
  i_4  =  0;
  for(;i_4 < 256;)
  {
    // BLOCK 2
    i_5  =  i_4 << 2;
    i_6  =  i_5 + i_3;
    adi_2[i_6]  =  0;
    i_7  =  i_4 + 1;
    i_4  =  i_7;
  }  // B2
  // BLOCK 3
  barrier(CLK_LOCAL_MEM_FENCE);
  i_8  =  get_global_id(0);
  i_9  =  i_8 + 1;
  // BLOCK 4 MERGES [3 5 ]
  i_10  =  i_8;
  for(;i_10 < i_9;)
  {
    // BLOCK 5
    i_11  =  i_10 + 6;
    l_12  =  (long) i_11;
    l_13  =  l_12 << 2;
    ul_14  =  ul_0 + l_13;
    i_15  =  *((__global int *) ul_14);
    i_16  =  i_15 & 255;
    i_17  =  i_16 << 2;
    i_18  =  i_17 + i_3;
    i_19  =  adi_2[i_18];
    i_20  =  i_19 + 1;
    adi_2[i_18]  =  i_20;
    i_21  =  i_10 + 1;
    i_10  =  i_21;
  }  // B5
  // BLOCK 6
  barrier(CLK_LOCAL_MEM_FENCE);
