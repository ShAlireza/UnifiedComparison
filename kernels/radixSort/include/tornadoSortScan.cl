#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_fp16 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void scan(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *input, __global uchar *sum)
{
  ulong ul_8, ul_43, ul_0, ul_15, ul_1;
  int i_44, i_45, i_46, i_39, i_40, i_35, i_37, i_38, i_31, i_32, i_33, i_34, i_60, i_61, i_62, i_55, i_56, i_57, i_58, i_51, i_52, i_53, i_54, i_47, i_49, i_50, i_11, i_12, i_9, i_10, i_3, i_4, i_5, i_63, i_27, i_28, i_29, i_30, i_23, i_24, i_25, i_19, i_20, i_21, i_22, i_16, i_17, i_18;
  long l_7, l_6, l_13, l_14, l_41, l_42;
  bool b_59, b_48, b_36, b_26;

  // BLOCK 0
  ul_0  =  (ulong) input;
  ul_1  =  (ulong) sum;
  __local int adi_2[512];
  i_3  =  get_global_id(0);
  i_4  =  i_3 << 1;
  i_5  =  i_4 + 6;
  l_6  =  (long) i_5;
  l_7  =  l_6 << 2;
  ul_8  =  ul_0 + l_7;
  i_9  =  *((__global int *) ul_8);
  i_10  =  get_local_id(0);
  i_11  =  i_10 << 1;
  adi_2[i_11]  =  i_9;
  i_12  =  i_4 + 7;
  l_13  =  (long) i_12;
  l_14  =  l_13 << 2;
  ul_15  =  ul_0 + l_14;
  i_16  =  *((__global int *) ul_15);
  i_17  =  i_11 + 1;
  adi_2[i_17]  =  i_16;
  i_18  =  i_11 + 2;
  i_19  =  get_local_size(0);
  i_20  =  i_19 << 1;
  i_21  =  i_20 >> 1;
  // BLOCK 1 MERGES [0 5 ]
  i_22  =  1;
  i_23  =  i_21;
  for(;i_23 >= 1;)
  {
    // BLOCK 2
    barrier(CLK_LOCAL_MEM_FENCE);
    i_24  =  i_23 >> 1;
    i_25  =  i_22 << 1;
    b_26  =  i_10 < i_23;
    if(b_26)
    {
      // BLOCK 3
      i_27  =  i_18 * i_22;
      i_28  =  i_27 + -1;
      i_29  =  adi_2[i_28];
      i_30  =  i_22 * i_17;
      i_31  =  i_30 + -1;
      i_32  =  adi_2[i_31];
      i_33  =  i_29 + i_32;
      adi_2[i_28]  =  i_33;
    }  // B3
    else
    {
      // BLOCK 4
    }  // B4
    // BLOCK 5 MERGES [4 3 ]
    i_34  =  i_25;
    i_35  =  i_24;
    i_22  =  i_34;
    i_23  =  i_35;
  }  // B5
  // BLOCK 6
  b_36  =  i_10 == 0;
  if(b_36)
  {
    // BLOCK 7
    i_37  =  i_20 + -1;
    i_38  =  adi_2[i_37];
    i_39  =  get_group_id(0);
    i_40  =  i_39 + 6;
    l_41  =  (long) i_40;
    l_42  =  l_41 << 2;
    ul_43  =  ul_1 + l_42;
    *((__global int *) ul_43)  =  i_38;
    adi_2[i_37]  =  0;
  }  // B7
  else
  {
    // BLOCK 8
  }  // B8
  // BLOCK 9 MERGES [8 7 ]
  // BLOCK 10 MERGES [9 14 ]
  i_44  =  i_22;
  i_45  =  1;
  for(;i_45 < i_20;)
  {
    // BLOCK 11
    barrier(CLK_LOCAL_MEM_FENCE);
    i_46  =  i_45 << 1;
    i_47  =  i_44 >> 1;
    b_48  =  i_10 < i_45;
    if(b_48)
    {
      // BLOCK 12
      i_49  =  i_47 * i_17;
      i_50  =  i_49 + -1;
      i_51  =  adi_2[i_50];
      i_52  =  i_18 * i_47;
      i_53  =  i_52 + -1;
      i_54  =  adi_2[i_53];
      adi_2[i_50]  =  i_54;
      i_55  =  adi_2[i_53];
      i_56  =  i_51 + i_55;
      adi_2[i_53]  =  i_56;
    }  // B12
    else
    {
      // BLOCK 13
    }  // B13
    // BLOCK 14 MERGES [13 12 ]
    i_57  =  i_47;
    i_58  =  i_46;
    i_44  =  i_57;
    i_45  =  i_58;
  }  // B14
  // BLOCK 15
  barrier(CLK_LOCAL_MEM_FENCE);
  b_59  =  i_10 == 0;
  if(b_59)
  {
    // BLOCK 16
    i_60  =  adi_2[i_11];
    *((__global int *) ul_8)  =  i_60;
    i_61  =  adi_2[i_17];
    *((__global int *) ul_15)  =  i_61;
  }  // B16
  else
  {
    // BLOCK 17
  }  // B17
  // BLOCK 18 MERGES [17 16 ]
  i_62  =  adi_2[i_11];
  *((__global int *) ul_8)  =  i_62;
  i_63  =  adi_2[i_17];
  *((__global int *) ul_15)  =  i_63;
  return;
}  //  kernel