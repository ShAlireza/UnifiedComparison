package org.fdl.operators.groupby;

import org.apache.arrow.flatbuf.Int;
import org.apache.hadoop.yarn.webapp.hamlet2.Hamlet;
import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.Config;
import org.fdl.operators.Operator;
import org.fdl.operators.filter.Filter;
import org.jetbrains.annotations.NotNull;
import uk.ac.manchester.tornado.api.*;
import uk.ac.manchester.tornado.api.annotations.Parallel;
import uk.ac.manchester.tornado.api.annotations.Reduce;
import uk.ac.manchester.tornado.api.common.Access;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.runtime.TornadoRuntime;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

public class GroupBy extends Operator {

    private final List<InternalRow> listInput;
    private final int key;
    private long executionTime = 0;
    private long tornadoDataGenerationTime = 0;
    private TornadoExecutionPlan executionPlan;

    private IntArray reduceGroupByResults;

    public GroupBy(List<InternalRow> listInput, int key, boolean runCPU) {
        this.listInput = listInput;
        this.key = key;
        this.runCPU = runCPU;
        this.tornadoSetup();
    }

    public static void reductionKernelContext(KernelContext context, IntArray secondKeys, IntArray results) {
        int globalIdx = context.globalIdx;
        int localIdx = context.localIdx;

        int[] localResults = context.allocateIntLocalArray(1000);
        for (int i = 0; i < 1000; i++) {
            localResults[i] = 0;
        }

        context.localBarrier();
        localResults[secondKeys.get(globalIdx)] = localResults[secondKeys.get(globalIdx)] + 1;

        context.globalBarrier();
        if (localIdx == 0) {
            for (int i = 0; i < 1000; i++) {
                results.set(i, results.get(i) + localResults[i]);
            }
        }
    }

    public static void mapGroupBy(IntArray firstKeys, IntArray reduceResults, IntArray mapResults) {
        for (@Parallel int i = 0; i < firstKeys.getSize(); i++) {
            int key = firstKeys.get(i);
            int value = reduceResults.get(key);

            mapResults.set(i, value);
        }
    }


    public static void reductionAddInts(IntArray input, @Reduce IntArray result) {
        for (@Parallel int i = 0; i < input.getSize(); i++) {
            result.set(0, result.get(0) + input.get(i));
        }
    }

    public static void reduceAddIntsKernelContext(KernelContext context, IntArray a, IntArray b) {
        int localIdx = context.localIdx;
        int localGroupSize = context.localGroupSizeX;
        int groupID = context.groupIdx; // Expose Group ID
        int id = localGroupSize * groupID + localIdx;

        for (int stride = (localGroupSize / 2); stride > 0; stride /= 2) {
            context.localBarrier();
            if (localIdx < stride) {
                a.set(id, a.get(id) + a.get(id + stride));
            }
        }
        if (localIdx == 0) {
            b.set(groupID, a.get(localIdx));
        }
    }

    @Override
    public void run() {
        long start = System.nanoTime();
        this.executionPlan.execute();
        executionTime = System.nanoTime() - start;
    }

    public void tornadoSetup() {
        IntArray inputs = new IntArray(this.listInput.size());

        IntArray reduceGroupByResults = new IntArray(100001);
//        IntArray mapGroupByResults = new IntArray(16);
//        IntArray result = IntArray.fromElements(0);

        long start = System.nanoTime();
        for (int i = 0; i < listInput.size(); i++) {
            inputs.set(i, listInput.get(i).getInt(this.key));
        }

        long end = System.nanoTime();

//        WorkerGrid worker = new WorkerGrid1D(mapGroupByResults.getSize());
//        GridScheduler gridScheduler = new GridScheduler("s0.t2", worker);
//        KernelContext context = new KernelContext();

        TornadoDevice device = this.getDevice();

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, inputs)
                .prebuiltTask("t0",
                        "reduceGroupBy",
                        Config.getInstance().getKernelsDir() + "/reduce.cl",
                        new Object[]{inputs, reduceGroupByResults},
                        new Access[]{Access.READ_ONLY, Access.READ_WRITE},
                        device,
                        new int[]{inputs.getSize()})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, reduceGroupByResults);
//                .transferToDevice(DataTransferMode.EVERY_EXECUTION, firstKeys)
//                .task("t1", GroupBy::mapGroupBy, firstKeys, reduceGroupByResults, mapGroupByResults)
//                .transferToHost(DataTransferMode.EVERY_EXECUTION, mapGroupByResults)
//                .task("t2", GroupBy::reduceAddIntsKernelContext, context, mapGroupByResults, result)
//                .transferToHost(DataTransferMode.EVERY_EXECUTION, result);

        ImmutableTaskGraph immutableTaskGraph = taskGraph.snapshot();
        executionPlan = new TornadoExecutionPlan(immutableTaskGraph);

        this.tornadoDataGenerationTime = (end - start);

        executionPlan.withWarmUp();

        this.reduceGroupByResults = reduceGroupByResults;
    }

    public void validate() {
        int count = 0;
        for (int i = 0; i < this.reduceGroupByResults.getSize(); i++) {
            count += this.reduceGroupByResults.get(i);
        }


        if (count == this.listInput.size()) {
            System.out.println("GroupBy was successful!");
        } else {
            System.out.println("GroupBy wasn't successful!");
            System.out.println("Total numbers in group by: " + count);
            System.out.println("Total number of keys: " + this.listInput.size());
        }
    }

    public long getTornadoDataGenerationTime() {
        return tornadoDataGenerationTime;
    }

    public long getExecutionTime() {
        return executionTime;
    }

    @NotNull
    @Override
    public Iterator<InternalRow> iterator() {
        return null;
    }
}
