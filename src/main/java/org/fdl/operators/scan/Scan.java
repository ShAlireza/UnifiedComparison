package org.fdl.operators.scan;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.Operator;
import org.jetbrains.annotations.NotNull;
import uk.ac.manchester.tornado.api.ImmutableTaskGraph;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.annotations.Parallel;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.runtime.TornadoRuntime;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

public class Scan extends Operator {
    private List<InternalRow> listInput;
    private int scanResultIndex;
    final private boolean runCPU;
    private long executionTime;
    private long tornadoDataGenerationTime;
    private TornadoExecutionPlan executionPlan;

    public Scan(List<InternalRow> listInput, boolean runCPU) {
        this.listInput = listInput;
        this.runCPU = runCPU;
        this.tornadoSetup();
    }

    public static void scan(IntArray orderKeys) {
        int key;
        for (@Parallel int i = 0; i < orderKeys.getSize(); i++) {
            key = orderKeys.get(i);
        }
    }

    public void tornadoSetup() {
        IntArray orderKeys = new IntArray(listInput.size());

        for (int i = 0; i < listInput.size(); i++) {
            orderKeys.set(i, listInput.get(i).getInt(0));
        }

        TornadoDevice device = TornadoRuntime.getTornadoRuntime().getBackend(0).getDevice(0);
        if (this.runCPU) {
            device = TornadoRuntime.getTornadoRuntime().getBackend(0).getDevice(1);
        }

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, orderKeys)
                .task("t0", Scan::scan, orderKeys);

        ImmutableTaskGraph immutableTaskGraph = taskGraph.snapshot();

        executionPlan = new TornadoExecutionPlan(immutableTaskGraph);
        executionPlan.withDevice(device);
        executionPlan.withWarmUp();
    }

    @Override
    public void run() {
        long start = System.nanoTime();
        executionPlan.execute();
        this.executionTime = (System.nanoTime() - start);
    }

    @Override
    public @NotNull Iterator<InternalRow> iterator() {
        this.scanResultIndex = 0;
        return new Scan.ScanIterator();
    }

    private class ScanIterator implements Iterator<InternalRow> {

        @Override
        public boolean hasNext() {
            return scanResultIndex < listInput.size();
        }

        @Override
        public InternalRow next() throws NoSuchElementException {
            if (scanResultIndex < listInput.size()) {
                return listInput.get(scanResultIndex++);
            }
            throw new NoSuchElementException("from scan operator");
        }
    }

    public long getExecutionTime() {
        return executionTime;
    }

    public long getTornadoDataGenerationTime() {
        return tornadoDataGenerationTime;
    }
}
