package org.fdl.operators.sortmergejoin;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeRow;
import org.apache.spark.sql.types.StructType;
import org.fdl.Config;
import org.fdl.Utils;
import org.fdl.operators.Operator;
import org.fdl.operators.sort.Sort;
import org.fdl.operators.sort.SortExec;
import org.fdl.operators.sort.SortRunner;
import org.fdl.operators.sort.UnsafeExternalRowSorter;
import org.jetbrains.annotations.NotNull;
import uk.ac.manchester.tornado.api.*;
import uk.ac.manchester.tornado.api.common.Access;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.enums.ProfilerMode;
import uk.ac.manchester.tornado.api.enums.TornadoDeviceType;
import uk.ac.manchester.tornado.api.enums.TornadoVMBackendType;
import uk.ac.manchester.tornado.api.exceptions.TornadoExecutionPlanException;
import uk.ac.manchester.tornado.api.runtime.TornadoRuntime;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import java.util.*;
import java.util.function.Consumer;

public class SortMergeJoin {
    private final List<UnsafeRow> firstTable;
    private final List<UnsafeRow> secondTable;
    private final int firstKey;
    private final int secondKey;
    private UnsafeExternalRowSorter sorter;
    private scala.collection.Iterator<InternalRow> sortedIterator;
    private boolean needToSort;
    private long executionTime;
    private final boolean runCPU;
    private final int groups;
    private final int items;
    private TornadoExecutionPlan executionPlan;
    private final short bits;
    private final short totalBits;
    private final short histosplit;
    private final int radix;
    private int sortResultIndex;
    private IntArray finalPermutation;

    public SortMergeJoin(List<UnsafeRow> firstTable, List<UnsafeRow> secondTable, int firstKey, int secondKey, boolean runCPU) {
        this.firstTable = firstTable;
        this.secondTable = secondTable;

        this.firstKey = firstKey;
        this.secondKey = secondKey;

        this.runCPU = runCPU;

        this.bits = 8;
        this.totalBits = 32;
        this.histosplit = 256;
        this.radix = 1 << this.bits;

        this.groups = 128;
        this.items = 16;
        this.sortResultIndex = 0;
    }

    public void tornadoSetup() {
        Sort firstTableSorter = new Sort(this.firstTable, null, null, this.runCPU);
        Sort secondTableSorter = new Sort(this.secondTable, null, null, this.runCPU);

        firstTableSorter.run();
        secondTableSorter.run();

        List<InternalRow> firsTableSorted = firstTableSorter.getMaterializedResult();
        List<InternalRow> secondTableSorted = secondTableSorter.getMaterializedResult();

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

    @Override
    public void run() {
        tornadoSetup();
    }

    public long getExecutionTime() {
        return executionTime;
    }

}
