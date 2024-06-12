package org.fdl.operators.sortmergejoin;

import org.apache.arrow.flatbuf.Int;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeRow;
import org.fdl.Config;
import org.fdl.Utils;
import org.fdl.operators.Operator;
import org.fdl.operators.sort.Sort;
import org.fdl.operators.sort.UnsafeExternalRowSorter;
import org.jetbrains.annotations.NotNull;
import uk.ac.manchester.tornado.api.*;
import uk.ac.manchester.tornado.api.common.Access;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.enums.TornadoDeviceType;
import uk.ac.manchester.tornado.api.enums.TornadoVMBackendType;
import uk.ac.manchester.tornado.api.runtime.TornadoRuntime;
import uk.ac.manchester.tornado.api.types.arrays.FloatArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import java.util.*;

public class SortMergeJoin extends Operator {
    private final List<InternalRow> firstTable;
    private final List<InternalRow> secondTable;
    private final int firstKey;
    private final int secondKey;
    private long executionTime;
    private TornadoExecutionPlan executionPlan;
    private List<InternalRow> firstTableSorted;
    private List<InternalRow> secondTableSorted;
    private IntArray results;
    private long setupTime;

    private final Sort firstTableSorter;
    private final Sort secondTableSorter;

    public SortMergeJoin(
            List<InternalRow> firstTable, List<InternalRow> secondTable, int firstKey, int secondKey, boolean runCPU
    ) {
        this.firstTable = firstTable;
        this.secondTable = secondTable;

        this.firstKey = firstKey;
        this.secondKey = secondKey;

        this.runCPU = runCPU;

        this.firstTableSorter = new Sort(this.firstTable, null, this.firstKey, this.runCPU);
        this.secondTableSorter = new Sort(this.secondTable, null, this.secondKey, this.runCPU);


        long start = System.nanoTime();
        this.tornadoSetup();
        setupTime = System.nanoTime() - start;
    }

    public static void sortMergeJoin(
            KernelContext context, IntArray firstKeys, int firstTableSize, IntArray secondKeys,
            int secondTableSize, IntArray sumAndCount
    ) {
        int localItems = 32 * 1024 / 4;
        int localSize = context.localGroupSizeX;

        int localId = context.localIdx;
        int globalId = context.globalIdx;

        int[] localData = context.allocateIntLocalArray(32 * 1024 / 4);

        int size = localItems / localSize;

        for (int i = 0; i < size; i++) {
            localData[localId * size + i] = secondKeys.get(globalId * size + i);
        }

        for (int i = 0; i < size; i++) {
            int key = localData[localId * size + i];

            int left = 0;
            int right = firstTableSize - 1;

            while (left <= right) {
                int mid = left + (right - left) / 2;
                int midKey = firstKeys.get(mid);

                if (midKey == key) {
                    TornadoVMIntrinsics.atomic_add(sumAndCount, 0, key);
                    TornadoVMIntrinsics.atomic_add(sumAndCount, 1, 1);
                }

                if (midKey < key) {
                    left = mid + 1;
                } else {
                    right = mid - 1;
                }
            }
        }

    }

    public void tornadoSetup() {

        firstTableSorter.run();
        secondTableSorter.run();

        this.firstTableSorted = firstTableSorter.getMaterializedResult();
        this.secondTableSorted = secondTableSorter.getMaterializedResult();

        System.out.println("First table sorted size: " + firstTableSorted.size());
        System.out.println("First table original size: " + firstTable.size());
        System.out.println("Second table sorted size: " + secondTableSorted.size());

        long[] resultKeysColumn = new long[firstTableSorted.size()];

        System.out.println("Checking result correctness!");
        for (int i = 0; i < firstTableSorted.size(); i++) {
            resultKeysColumn[i] = firstTableSorted.get(i).getInt(this.firstKey);
        }
        System.out.println("First key: " + resultKeysColumn[0]);
        System.out.println("Middle key: " + resultKeysColumn[(resultKeysColumn.length - 1) / 2]);
        System.out.println("Last key: " + resultKeysColumn[resultKeysColumn.length - 1]);

        if (Utils.isSorted(resultKeysColumn))
            System.out.println("Input successfully sorted!");
        else
            System.out.println("Sort failed!");

        TornadoDevice device = this.getDevice();

        KernelContext context = new KernelContext();
        IntArray firstKeys = new IntArray(this.firstTable.size());

        for (int i = 0; i < this.firstTable.size(); i++) {
            firstKeys.set(i, this.firstTableSorted.get(i).getInt(this.firstKey));
        }

        int localGroupDataSize = 40 * 1024 / 4;
        if (this.runCPU) {
            localGroupDataSize = 24 * 1024 / 4;
        }
        int baseSize = this.secondTable.size();
        int rest = baseSize % localGroupDataSize;
        int size = rest == 0 ? baseSize : (baseSize - rest + localGroupDataSize);

        int numGroups = size / localGroupDataSize;
        int localSize = 1024;
        int globalSize = numGroups * localSize;


        IntArray secondKeys = new IntArray(size);

        for (int i = 0; i < this.secondTable.size(); i++) {
            secondKeys.set(i, this.secondTableSorted.get(i).getInt(this.secondKey));
        }

        for (int i = secondTable.size(); i < size; i++) {
            secondKeys.set(i, 999999999);
        }

        IntArray firstTableSize = IntArray.fromElements(firstKeys.getSize());
        IntArray secondTableSize = IntArray.fromElements(secondKeys.getSize());

        IntArray sumAndCount = IntArray.fromElements(0, 0);


        WorkerGrid workerGrid = new WorkerGrid1D(globalSize);
        workerGrid.setLocalWork(localSize, 1, 1);

        GridScheduler gridScheduler = new GridScheduler();
        gridScheduler.setWorkerGrid("s0.t0", workerGrid);

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.FIRST_EXECUTION, firstKeys, secondKeys, firstTableSize, secondTableSize)
                .prebuiltTask("t0",
                        "sortMergeJoin",
                        Config.getInstance().getKernelsDir() + "/sortMergeJoin.cl",
                        new Object[]{firstKeys, firstTableSize, secondKeys, secondTableSize, sumAndCount},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{(int) workerGrid.getGlobalWork()[0]}
                )
                .transferToHost(DataTransferMode.EVERY_EXECUTION, sumAndCount);

        executionPlan = new TornadoExecutionPlan(
                taskGraph.snapshot()
        ).withGridScheduler(gridScheduler).withDevice(device);

        executionPlan.withWarmUp();
        results = sumAndCount;
    }

    public void run() {
        long start = System.nanoTime();
        executionPlan.execute();
        executionTime = System.nanoTime() - start;

        System.out.println("Sum: " + results.get(0) + "    Count: " + results.get(1));
        System.out.println("First table sort kernel time: " + firstTableSorter.getTotalKernelTime());
        System.out.println("Second table sort kernel time: " + secondTableSorter.getTotalKernelTime());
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
