#pragma OPENCL EXTENSION cl_khr_fp64 : enable  
#pragma OPENCL EXTENSION cl_khr_fp16 : enable  
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable  
__kernel void histogram(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *keys, __global int* length, __global int* pass, __global uchar *globalHistograms)
{
  ulong ul_15, ul_0, ul_1, ul_35; 
  int i_31, i_32, i_27, i_28, i_29, i_30, i_23, i_24, i_25, i_26, i_19, i_20, i_21, i_22, i_36, i_16, i_17, i_18, i_11, i_12, i_7, i_8, i_9, i_10, i_3, i_4, i_5, i_6; 
  long l_33, l_14, l_34, l_13; 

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
  i_9  =  i_8 * 11722;
  i_10  =  i_9 + 11722;
  // BLOCK 4 MERGES [3 5 ]
  i_11  =  i_9;
  for(;i_11 < i_10;)
  {
    // BLOCK 5
    i_12  =  i_11 + 6;
    l_13  =  (long) i_12;
    l_14  =  l_13 << 2;
    ul_15  =  ul_0 + l_14;
    i_16  =  *((__global int *) ul_15);
    i_17  =  (i_16 << (pass[0 + 6] * 8) & 255;
    i_18  =  i_17 << 2;
    i_19  =  i_18 + i_3;
    i_20  =  adi_2[i_19];
    i_21  =  i_20 + 1;
    adi_2[i_19]  =  i_21;
    i_22  =  i_11 + 1;
    i_11  =  i_22;
  }  // B5
  // BLOCK 6
  barrier(CLK_LOCAL_MEM_FENCE);
  i_23  =  get_group_id(0);
  i_24  =  i_23 << 2;
  i_25  =  i_24 + i_3;
  i_26  =  i_25 + 6;
  // BLOCK 7 MERGES [6 8 ]
  i_27  =  0;
  for(;i_27 < 256;)
  {
    // BLOCK 8
    i_28  =  i_27 << 2;
    i_29  =  i_28 + i_3;
    i_30  =  adi_2[i_29];
    i_31  =  i_27 << 9;
    i_32  =  i_31 + i_26;
    l_33  =  (long) i_32;
    l_34  =  l_33 << 2;
    ul_35  =  ul_1 + l_34;
    *((__global int *) ul_35)  =  i_30;
    i_36  =  i_27 + 1;
    i_27  =  i_36;
  }  // B8
  // BLOCK 9
  return;
}  //  kernel


