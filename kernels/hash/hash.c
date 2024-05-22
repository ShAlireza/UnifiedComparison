#define _CRT_SECURE_NO_WARNINGS
#define PROGRAM_FILE "hash.cl"
#define INSERT "gpu_hashtable_insert"
#define LOOKUP "gpu_hashtable_lookup"
#define DELETE "gpu_hashtable_delete"

#include <stdio.h>
#include <stdlib.h>
#include <sys/types.h>

#ifdef MAC
#include <OpenCL/cl.h>
#else  
#include <CL/cl.h>
#endif

#define kHashTableCapacity 1024
#define kEmpty 0xffffffff

struct KeyValue {
    uint32_t key;
    uint32_t value;
};

int main() {

    
   /* Host/device data structures */
   cl_platform_id platform[2];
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
   
   /* Data and buffers */
   struct KeyValue kvs[4] = {{1, 100}, {2, 200}, {3, 300}, {1024, 4440}}; 
   struct KeyValue hash_table[kHashTableCapacity];
   for (int i = 0; i < kHashTableCapacity; i++) {
    hash_table[i].key = kEmpty;
    hash_table[i].value = 0;  // Assuming 0 is a valid default value for value fields
   } 
   cl_mem bufHashTable, bufKVs;

   /* Identify a platform */
   err = clGetPlatformIDs(2, platform, NULL);
   if(err < 0) {
      perror("Couldn't find any platforms");
      exit(1);
   }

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
   uint32_t num_kv_pairs = 4; 

   /* Create CL buffers to hold input and output data */
   bufHashTable = clCreateBuffer(context, CL_MEM_READ_WRITE | 
      CL_MEM_COPY_HOST_PTR, sizeof(struct KeyValue)*kHashTableCapacity, hash_table, &err);
   bufKVs = clCreateBuffer(context, CL_MEM_READ_WRITE | 
      CL_MEM_COPY_HOST_PTR, sizeof(struct KeyValue)*num_kv_pairs, kvs, NULL);

   /* Set kernel arguments for each kernel */
   
   clSetKernelArg(insert_kernel, 0, sizeof(cl_mem), &bufHashTable);
   clSetKernelArg(insert_kernel, 1, sizeof(cl_mem), &bufKVs);
   clSetKernelArg(insert_kernel, 2, sizeof(uint32_t), &num_kv_pairs);

   clSetKernelArg(lookup_kernel, 0, sizeof(cl_mem), &bufHashTable);
   clSetKernelArg(lookup_kernel, 1, sizeof(cl_mem), &bufKVs);
   clSetKernelArg(lookup_kernel, 2, sizeof(uint32_t), &num_kv_pairs);

   clSetKernelArg(delete_kernel, 0, sizeof(cl_mem), &bufHashTable);
   clSetKernelArg(delete_kernel, 1, sizeof(cl_mem), &bufKVs);
   clSetKernelArg(delete_kernel, 2, sizeof(uint32_t), &num_kv_pairs);
   /* Create a CL command queue for the device */
   queue = clCreateCommandQueueWithProperties(context, device, 0, &err);
   if(err < 0) {
      perror("Couldn't create the command queue");
      exit(1);   
   }
   /* Enqueue the command queue to the device for each operation */
   size_t global_work_size = 4; // Number of key-value pairs
   err = clEnqueueNDRangeKernel(queue, insert_kernel, 1, NULL, &global_work_size, 
      NULL, 0, NULL, NULL);
   if(err < 0) {
      perror("Couldn't enqueue the insert kernel execution command");
      exit(1);   
   }
   /* Enqueue lookup kernel */
   err = clEnqueueNDRangeKernel(queue, lookup_kernel, 1, NULL, &global_work_size, 
      NULL, 0, NULL, NULL);
   if(err < 0) {
      perror("Couldn't enqueue the lookup kernel execution command");
      exit(1);   
   }
   /* Enqueue delete kernel */
   err = clEnqueueNDRangeKernel(queue, delete_kernel, 1, NULL, &global_work_size, 
      NULL, 0, NULL, NULL);
   if(err < 0) {
      perror("Couldn't enqueue the delete kernel execution command");
      exit(1);   
   }
   /* Read the result */
   err = clEnqueueReadBuffer(queue, bufKVs, CL_TRUE, 0, sizeof(struct KeyValue)*num_kv_pairs, 
      kvs, 0, NULL, NULL);
   
   
   if(err < 0) {
      perror("Couldn't enqueue the read buffer command");
      exit(1);   
   }
   /* Check the output */
   printf("Key-Value pair results:\n");
   for(int i = 0; i < num_kv_pairs; i++) {
      printf("Key: %u, Value: %u\n", kvs[i].key, kvs[i].value);
      fflush(stdout);  
   }

   // check values after deletion
   clSetKernelArg(lookup_kernel, 0, sizeof(cl_mem), &bufHashTable);
   clSetKernelArg(lookup_kernel, 1, sizeof(cl_mem), &bufKVs);
   clSetKernelArg(lookup_kernel, 2, sizeof(uint32_t), &num_kv_pairs);

   err = clEnqueueNDRangeKernel(queue, lookup_kernel, 1, NULL, &global_work_size, 
      NULL, 0, NULL, NULL);
   if(err < 0) {
      perror("Couldn't enqueue the insert kernel execution command");
      exit(1);   
   }

   err = clEnqueueReadBuffer(queue, bufKVs, CL_TRUE, 0, sizeof(struct KeyValue)*num_kv_pairs, 
      kvs, 0, NULL, NULL);
   
   
   if(err < 0) {
      perror("Couldn't enqueue the read buffer command");
      exit(1);   
   }
   /* Check the output */
   printf("Key-Value pair results:\n");
   for(int i = 0; i < num_kv_pairs; i++) {
      printf("Key: %u, Value: %u\n", kvs[i].key, kvs[i].value);
      fflush(stdout);  
   }

   struct KeyValue newKvs[4] = {{1, 22}, {2, 33}, {3, 44}, {1024, 444}}; 
   cl_mem newBufKVs = clCreateBuffer(context, CL_MEM_READ_WRITE | 
   CL_MEM_COPY_HOST_PTR, sizeof(struct KeyValue)*num_kv_pairs, newKvs, NULL);
   // insert again
   clSetKernelArg(insert_kernel, 0, sizeof(cl_mem), &bufHashTable);
   clSetKernelArg(insert_kernel, 1, sizeof(cl_mem), &newBufKVs);
   clSetKernelArg(insert_kernel, 2, sizeof(uint32_t), &num_kv_pairs);

   err = clEnqueueNDRangeKernel(queue, insert_kernel, 1, NULL, &global_work_size, 
      NULL, 0, NULL, NULL);
   if(err < 0) {
      perror("Couldn't enqueue the insert kernel execution command");
      exit(1);   
   }

   err = clEnqueueReadBuffer(queue, newBufKVs, CL_TRUE, 0, sizeof(struct KeyValue)*num_kv_pairs, 
      newKvs, 0, NULL, NULL);
   
   
   if(err < 0) {
      perror("Couldn't enqueue the read buffer command");
      exit(1);   
   }
   /* Check the output */
   printf("Key-Value pair results:\n");
   for(int i = 0; i < num_kv_pairs; i++) {
      printf("Key: %u, Value: %u\n", newKvs[i].key, newKvs[i].value);
      fflush(stdout);  
   }

   /* Deallocate resources */
   clReleaseMemObject(bufHashTable);
   clReleaseMemObject(bufKVs);
   clReleaseKernel(insert_kernel);
   clReleaseKernel(lookup_kernel);
   clReleaseKernel(delete_kernel);
   clReleaseCommandQueue(queue);
   clReleaseProgram(program);
   clReleaseContext(context);

   return 0;
}