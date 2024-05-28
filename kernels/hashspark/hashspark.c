#define _CRT_SECURE_NO_WARNINGS
#define PROGRAM_FILE "hashspark.cl"
#define INSERT "gpu_hashtable_insert"
#define LOOKUP "gpu_hashtable_lookup"
#define DELETE "gpu_hashtable_delete"

#include <stdio.h>
#include <stdlib.h>
#include <sys/types.h>
#include <time.h>

#ifdef MAC
#include <OpenCL/cl.h>
#else  
#include <CL/cl.h>
#endif

#define kHashTableCapacity 131072
#define kEmpty 0xffffffff




int firstSlot(int key) {
    long h = key * 0x9E3779B9L;
    return (int)(h ^ (h >> 32)) &  (kHashTableCapacity * 2 - 2);
}

int nextSlot(int pos) {
    return (pos + 1) & (kHashTableCapacity * 2 - 2);
}


void check_insertion_and_lookup(cl_context context, cl_command_queue queue, cl_kernel insert_kernel, cl_kernel lookup_kernel, cl_int err) {
   int hash_table[kHashTableCapacity * 2];
    for (int i = 0; i < kHashTableCapacity; i++) {
        hash_table[i*2] = kEmpty;
        hash_table[i*2+1] = 0;  // Assuming 0 is a valid default value for value fields
    } 
    
    int numKvs = 10;
    int kvs[numKvs*2];
    for (int i = 0; i < numKvs; i++) {
        kvs[i*2] = i+1;
        kvs[i*2+1] = i+2;
      //   printf("first slot for key %d is %d \n",kvs[i*2], firstSlot(kvs[i*2]));
        
    } 

    int newKvs[numKvs*2];

    cl_mem bufHashTable, bufKVs, newBufKVs;
    uint32_t num_kv_pairs = numKvs; 

    /* Create CL buffers to hold input and output data */
    bufHashTable = clCreateBuffer(context, CL_MEM_READ_WRITE | 
        CL_MEM_COPY_HOST_PTR, 2 * sizeof(int) * kHashTableCapacity, hash_table, &err);
    bufKVs = clCreateBuffer(context, CL_MEM_READ_WRITE | 
        CL_MEM_COPY_HOST_PTR, 2 * sizeof(int) * num_kv_pairs, kvs, NULL);
   newBufKVs = clCreateBuffer(context, CL_MEM_READ_WRITE | 
        CL_MEM_COPY_HOST_PTR, 2 * sizeof(int) * num_kv_pairs, kvs, NULL);
 

    /* Set kernel arguments for insertion kernel */
    clSetKernelArg(insert_kernel, 0, sizeof(cl_mem), &bufHashTable);
    clSetKernelArg(insert_kernel, 1, sizeof(cl_mem), &bufKVs);
    clSetKernelArg(insert_kernel, 2, sizeof(uint32_t), &num_kv_pairs);

    /* Enqueue the command queue to the device for the insertion operation */
    size_t global_work_size = numKvs; // Number of key-value pairs
    err = clEnqueueNDRangeKernel(queue, insert_kernel, 1, NULL, &global_work_size, NULL, 0, NULL, NULL);
    if (err < 0) {
        perror("Couldn't enqueue the insert kernel execution command");
        exit(1);   
    }
    clFinish(queue);

    /* Set kernel arguments for lookup kernel */
    clSetKernelArg(lookup_kernel, 0, sizeof(cl_mem), &bufHashTable);
    clSetKernelArg(lookup_kernel, 1, sizeof(cl_mem), &newBufKVs);
    clSetKernelArg(lookup_kernel, 2, sizeof(uint32_t), &num_kv_pairs);

    /* Enqueue the command queue to the device for the lookup operation */
    err = clEnqueueNDRangeKernel(queue, lookup_kernel, 1, NULL, &global_work_size, NULL, 0, NULL, NULL);
    if (err < 0) {
        perror("Couldn't enqueue the lookup kernel execution command");
        exit(1);   
    }
    clFinish(queue);

    /* Read back the key-value pairs to verify lookup */
    err = clEnqueueReadBuffer(queue, newBufKVs, CL_TRUE, 0, 2 * sizeof(int) * num_kv_pairs, newKvs, 0, NULL, NULL);
    if (err < 0) {
        perror("Couldn't enqueue the read buffer command");
        exit(1);   
    }

    // Verify the looked-up values
    for (int i = 0; i < numKvs; i++) {
      printf("lookup key: %d, value: %d\n", newKvs[i*2], newKvs[i*2+1]);
        if (newKvs[i*2+1] != i+2) {
            printf("Lookup test failed at key %u: expected %u, got %u\n", newKvs[i*2], i+2, newKvs[i*2+1]);
            exit(1);
        }
    }
    printf("Lookup test passed.\n");

    // check hash table
   int final_hash_table[kHashTableCapacity*2];
   fflush(stdout);
   err = clEnqueueReadBuffer(queue, bufHashTable, CL_TRUE, 0, 2 *sizeof(int) * kHashTableCapacity, final_hash_table, 0, NULL, NULL);
    if (err < 0) {
        perror("Couldn't enqueue the read buffer command");
        exit(1);   
    }
    
    int indexes[10] = {227768, 193394, 159018, 124646, 90270, 55892, 21514, 249292, 214916, 180540};
    for (int i = 0; i < 10; i++) {
      printf("hash table at index %d has key %d and value %d\n", indexes[i], final_hash_table[indexes[i]], final_hash_table[indexes[i]+1]);

    }
    

    clReleaseMemObject(bufHashTable);
    clReleaseMemObject(bufKVs);
    clReleaseMemObject(newBufKVs);
}

void run_experiment(cl_context context, cl_command_queue queue, cl_kernel kernel, cl_int err) {
   time_t start_time = time(NULL);
   time_t current_time = start_time;
   int count = 0;
   while (difftime(current_time, start_time) < 10.0) {
      int hash_table[kHashTableCapacity * 2];
    for (int i = 0; i < kHashTableCapacity; i++) {
        hash_table[i*2] = kEmpty;
        hash_table[i*2+1] = 0;  // Assuming 0 is a valid default value for value fields
    } 
    
      int numKvs = 512;
    int kvs[numKvs*2];
    for (int i = 0; i < numKvs; i++) {
        kvs[i*2] = i+1;
        kvs[i*2+1] = i+2;
      //   printf("first slot for key %d is %d \n",kvs[i*2], firstSlot(kvs[i*2]));
    } 

      cl_mem bufHashTable, bufKVs;
      uint32_t num_kv_pairs = numKvs; 
      bufHashTable = clCreateBuffer(context, CL_MEM_READ_WRITE | 
        CL_MEM_COPY_HOST_PTR, 2 * sizeof(int) * kHashTableCapacity, hash_table, &err);
      bufKVs = clCreateBuffer(context, CL_MEM_READ_WRITE | 
        CL_MEM_COPY_HOST_PTR, 2 * sizeof(int) * num_kv_pairs, kvs, NULL);
 
      
      clSetKernelArg(kernel, 0, sizeof(cl_mem), &bufHashTable);
      clSetKernelArg(kernel, 1, sizeof(cl_mem), &bufKVs);
      clSetKernelArg(kernel, 2, sizeof(uint32_t), &num_kv_pairs);

      
      /* Enqueue the command queue to the device for the insertion operation */
    size_t global_work_size = numKvs; // Number of key-value pairs
    err = clEnqueueNDRangeKernel(queue, kernel, 1, NULL, &global_work_size, NULL, 0, NULL, NULL);
    if (err < 0) {
        perror("Couldn't enqueue the insert kernel execution command");
        exit(1);   
    }
    clFinish(queue);

      clReleaseMemObject(bufHashTable);
      clReleaseMemObject(bufKVs);
      current_time = time(NULL);
      count++;
   }
    printf("throughput: %d operations in %.6f seconds\n", 512 * count, (double)(current_time - start_time));

   
   
}

int main() {

   /* Seed the random number generator */
   srand(time(NULL));
   /* Host/device data structures */
   cl_platform_id platform[3];
   cl_device_id device;
   cl_context context;
   cl_command_queue queue;
   cl_int err;

   /* Program/kernel data structures */
   cl_program program;
   FILE *program_handle;
   char *program_buffer, *program_log;
   size_t program_size, log_size;
   cl_kernel insert_kernel, lookup_kernel, delete_kernel; 

   /* Identify a platform */
   err = clGetPlatformIDs(3, platform, NULL);
   if(err < 0) {
      perror("Couldn't find any platforms");
      exit(1);
   }
   
   /* Data and buffers */
   /* Access a device */
   err = clGetDeviceIDs(platform[1], CL_DEVICE_TYPE_CPU, 1, &device, NULL);
   if(err < 0) {
      perror("Couldn't find any devices");
      exit(1);
   }

   /* Create the context */
   context = clCreateContext(NULL, 1, &device, NULL, NULL, &err);
   if(err < 0) {
      perror("Couldn't create a context");
      exit(1);   
   }

   /* Read program file and place content into buffer */
   program_handle = fopen(PROGRAM_FILE, "r");
   if(program_handle == NULL) {
      perror("Couldn't find the program file");
      exit(1);   
   }
   fseek(program_handle, 0, SEEK_END);
   program_size = ftell(program_handle);
   rewind(program_handle);
   program_buffer = (char*)malloc(program_size + 1);
   program_buffer[program_size] = '\0';
   fread(program_buffer, sizeof(char), program_size, program_handle);
   fclose(program_handle);

   /* Create program from file */
   program = clCreateProgramWithSource(context, 1, 
      (const char**)&program_buffer, &program_size, &err);
   if(err < 0) {
      perror("Couldn't create the program");
      exit(1);   
   }
   free(program_buffer);

   /* Build program */
   err = clBuildProgram(program, 0, NULL, NULL, NULL, NULL);
   if(err < 0) {
      /* Find size of log and print to std output */
      clGetProgramBuildInfo(program, device, CL_PROGRAM_BUILD_LOG, 
            0, NULL, &log_size);
      program_log = (char*) malloc(log_size + 1);
      program_log[log_size] = '\0';
      clGetProgramBuildInfo(program, device, CL_PROGRAM_BUILD_LOG, 
            log_size + 1, program_log, NULL);
      printf("%s\n", program_log);
      free(program_log);
      exit(1);
   }

   /* Create kernels */
   insert_kernel = clCreateKernel(program, INSERT, &err);
   lookup_kernel = clCreateKernel(program, LOOKUP, &err);
   delete_kernel = clCreateKernel(program, DELETE, &err);
   if(err < 0) {
      perror("Couldn't create the kernel");
      exit(1);   
   }

   /* Create a CL command queue for the device */
   queue = clCreateCommandQueueWithProperties(context, device, 0, &err);
   if(err < 0) {
      perror("Couldn't create the command queue");
      exit(1);   
   }
   // check_insertion_and_lookup(context, queue, insert_kernel, lookup_kernel, err);
   printf("insert: ");
   run_experiment(context, queue, insert_kernel, err);
   printf("lookup: ");
   run_experiment(context, queue, lookup_kernel, err);
   printf("delete: ");
   run_experiment(context, queue, delete_kernel, err);

   

   

   
   
   
   
   // /* Read the result */
   // err = clEnqueueReadBuffer(queue, bufKVs, CL_TRUE, 0, sizeof(struct KeyValue)*num_kv_pairs, 
   //    kvs, 0, NULL, NULL);
   
   
   // if(err < 0) {
   //    perror("Couldn't enqueue the read buffer command");
   //    exit(1);   
   // }

   /* Deallocate resources */
   
   clReleaseKernel(insert_kernel);
   clReleaseKernel(lookup_kernel);
   clReleaseKernel(delete_kernel);
   clReleaseCommandQueue(queue);
   clReleaseProgram(program);
   clReleaseContext(context);

   return 0;
}
