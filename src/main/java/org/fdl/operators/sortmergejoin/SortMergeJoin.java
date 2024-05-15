package org.fdl.operators.sortmergejoin;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeRow;
import org.fdl.Config;
import org.fdl.Utils;
import org.fdl.operators.sort.Sort;
import org.fdl.operators.sort.UnsafeExternalRowSorter;
import uk.ac.manchester.tornado.api.*;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.TornadoDeviceType;
import uk.ac.manchester.tornado.api.enums.TornadoVMBackendType;
import uk.ac.manchester.tornado.api.runtime.TornadoRuntime;
import uk.ac.manchester.tornado.api.types.arrays.FloatArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import java.util.*;

public class SortMergeJoin {
    private final List<UnsafeRow> firstTable;
    private final List<UnsafeRow> secondTable;
    private final int firstKey;
    private final int secondKey;
    private long executionTime;
    private final boolean runCPU;
    private TornadoExecutionPlan executionPlan;
    private List<InternalRow> firstTableSorted;
    private List<InternalRow> secondTableSorted;

    public SortMergeJoin(
            List<UnsafeRow> firstTable, List<UnsafeRow> secondTable, int firstKey, int secondKey, boolean runCPU
    ) {
        this.firstTable = firstTable;
        this.secondTable = secondTable;

        this.firstKey = firstKey;
        this.secondKey = secondKey;

        this.runCPU = runCPU;
    }

    public static void sortMergeJoin(
            KernelContext context, IntArray firstKeys, IntArray secondKeys, FloatArray mergeData, IntArray sumAndCount
    ) {
//        int
    }

    public void tornadoSetup() {
        Sort firstTableSorter = new Sort(this.firstTable, null, null, this.runCPU);
        Sort secondTableSorter = new Sort(this.secondTable, null, null, this.runCPU);

        firstTableSorter.run();
        secondTableSorter.run();

        this.firstTableSorted = firstTableSorter.getMaterializedResult();
        this.secondTableSorted = secondTableSorter.getMaterializedResult();

        TornadoDevice device = null;
        TornadoDeviceType deviceType = this.runCPU ? TornadoDeviceType.CPU : TornadoDeviceType.GPU;
        try {
            device = Utils.getDevice(
                    TornadoRuntime.getTornadoRuntime(),
                    TornadoVMBackendType.OPENCL,
                    deviceType
            );
        } catch (Exception e) {
            e.printStackTrace();
        }


        executionPlan = new TornadoExecutionPlan().withDevice(device);

        executionPlan.withWarmUp();
        executionPlan.execute();
    }

    public void run() {
        tornadoSetup();
    }

    public long getExecutionTime() {
        return executionTime;
    }

}
