#define kEmpty 0xffffffff

typedef struct {
    int key;
    int value;
} KeyValue;

int first_slot(long key, uint mask) {
    long h = key * 0x9E3779B9;
    return ((int) (h ^ (h >> 32))) & mask;
}


int next_slot(int pos, uint mask) {
    return (pos + 2) & mask;
}

#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void filterLineitem(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *lineitem, __global uchar *results)
{

  int index = get_global_id(0);
  int rowSize = 4 * 4;

  int startingPoint = index * rowSize + 24;
  
  int value = *((__global int *)(lineitem + startingPoint + 3 * 4));

  if (value > 9204) {
    results[index + 24] = 1;
  } else {
    results[index + 24] = 0;
  }

  return;
}


#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void filterCustomer(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *customer, __global uchar *results)
{

  int index = get_global_id(0);
  int rowSize = 4 * 2;

  int startingPoint = index * rowSize + 24;
  
  int value = *((__global int *)(customer + startingPoint + 4));

  if (value == 0) {
    results[index + 24] = 1;
  } else {
    results[index + 24] = 0;
  }

  return;
}


#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void filterOrders(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *orders, __global uchar *results)
{

  int index = get_global_id(0);
  int rowSize = 4 * 3;

  int startingPoint = index * rowSize + 24;
  
  int value = *((__global int *)(orders + startingPoint + 2 * 4));

  if (value < 9204) {
    results[index + 24] = 1;
  } else {
    results[index + 24] = 0;
  }

  return;
}

__kernel void hashtable_insert_order(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global uchar *orders, __global int *numkvs, __global int *mask) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {

        int ordersRowSize = 4 * 3;
        int ordersStartingPoint = threadid * ordersRowSize + 24;

        int key = *((__global int *)(orders + ordersStartingPoint + 0));

        int pos = first_slot((long)key, mask[0 + 6]);

        while (1) {
          int prev = atomic_cmpxchg(&hashtable[pos / 2 + 3].key, kEmpty, key);


          if (prev == kEmpty || prev == key) {
            hashtable[pos / 2 + 3].value = 1;
            return;
          }

          pos = next_slot(pos, mask[0 + 6]);
        }

    }
}

// HashJoin
__kernel void hashtable_join_lineitemOrder(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global uchar* lineitem, __global int *numkvs, __global uchar *result, __global int *mask) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {
        int lineitemRowSize = 4 * 4;
        int lineitemStartingPoint = threadid * lineitemRowSize + 24;
        int key = *((__global int *)(lineitem + lineitemStartingPoint + 0));

        int pos = first_slot((long) key, mask[0 + 6]);

        while (1) {
            if (hashtable[pos / 2 + 3].key == key) {
                result[threadid + 24] = 1;
                return;
            }
            if (hashtable[pos / 2 + 3].key == kEmpty) {
                return;
            }
            pos = next_slot(pos, mask[0 + 6]);
        }
    }
}

__kernel void hashtable_insert_customer(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global KeyValue *orders, __global int *numkvs, __global int *mask) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {

        int key = orders[threadid + 3].key;

        int pos = first_slot((long)key, mask[0 + 6]);

        while (1) {
          int prev = atomic_cmpxchg(&hashtable[pos / 2 + 3].key, kEmpty, key);

          if (prev == kEmpty || prev == key) {
            hashtable[pos / 2 + 3].value = 1;
            return;
          }

          pos = next_slot(pos, mask[0 + 6]);
        }

    }
}

// HashJoin
__kernel void hashtable_join_orderCustomer(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global KeyValue* hashtable, __global uchar* order, __global int *numkvs, __global uchar *result, __global int *mask) {
    int threadid = get_global_id(0);
    if (threadid < numkvs[0 + 6]) {
        int ordersRowSize = 4 * 3;

        int ordersStartingPoint = threadid * ordersRowSize + 24;
        int key = *((__global int *)(orders + ordersStartingPoint + 4));


        int pos = first_slot((long) key, mask[0 + 6]);

        while (1) {
            if (hashtable[pos / 2 + 3].key == key) {
                result[threadid + 24] = 1;
                return;
            }
            if (hashtable[pos / 2 + 3].key == kEmpty) {
                return;
            }
            pos = next_slot(pos, mask[0 + 6]);
        }
    }
}

#pragma OPENCL EXTENSION cl_khr_fp64 : enable
#pragma OPENCL EXTENSION cl_khr_int64_base_atomics : enable
__kernel void joinCustomerOrders(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *customer, __global uchar *orders, __global uchar *result)
{
    int customerIndex = get_global_id(0);
    int ordersIndex = get_global_id(1);

    int customerRowSize = 4 * 2;
    int ordersRowSize = 4 * 3;

    int customerStartingPoint = customerIndex * customerRowSize + 24;
    int ordersStartingPoint = ordersIndex * ordersRowSize + 24;
  
    int customerValue = *((__global int *)(customer + customerStartingPoint + 0));
    int orderValue = *((__global int *)(orders + ordersStartingPoint + 4));

    if (customerValue == orderValue) {
        result[ordersIndex + 24] = 1;
    }

    return;
}


__kernel void aggregation(__global long *_kernel_context, __constant uchar *_constant_region, __local uchar *_local_region, __global int *_atomics, __global uchar *lineitem, __global long *result)
{

  int index = get_global_id(0);
  int rowSize = 4 * 4;

  int startingPoint = index * rowSize + 24;
  
  int value = *((__global int *)(lineitem + startingPoint + 0));
  
  float extendedprice = *((__global float *)(lineitem + startingPoint + 1 * 4));
  float discount = *((__global float *)(lineitem + startingPoint + 2 * 4));

  atom_add(result + 3, (long)(extendedprice * (1 - discount)));

  return;
}


