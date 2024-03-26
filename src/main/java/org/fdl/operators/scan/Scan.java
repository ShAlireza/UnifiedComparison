package org.fdl.operators.scan;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.Operator;
import org.fdl.operators.filter.Filter;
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

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

public class Scan extends Operator {
    private List<InternalRow> listInput;
    private String threadName;
    private int scanResultIndex;
    final private byte[] tableBytes;
    final private int rowSize;
    private boolean runCPU = false;
    private long executionTime;
    private long tornadoDataGenerationTime;
    private TornadoExecutionPlan executionPlan;

    public Scan(List<InternalRow> listInput, byte[] tableBytes, int rowSize, boolean runCPU) {
        this.listInput = listInput;
        this.runCPU = runCPU;
        this.tableBytes = tableBytes;
        this.rowSize = rowSize;
        if (!runCPU) {
            this.tornadoSetup();
        }
    }

    public static void tornadoScanColumns(IntArray orderKeys) {
        int key;
        for (@Parallel int i = 0; i < orderKeys.getSize(); i++) {
            key = orderKeys.get(i);
        }
    }

    public void tornadoSetup() {
        ByteArray byteArray = ByteArray.fromArray(this.tableBytes);
        IntArray orderKeys = new IntArray(listInput.size());

        for (int i = 0; i < listInput.size(); i++) {
            orderKeys.set(i, listInput.get(i).getInt(0));
        }

        TornadoDevice device = TornadoRuntime.getTornadoRuntime().getDriver(0).getDevice(0);
        if (this.runCPU) {
            device = TornadoRuntime.getTornadoRuntime().getDriver(0).getDevice(1);
        }

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, byteArray)
                .task("t0", Scan::tornadoScanColumns, orderKeys);

        ImmutableTaskGraph immutableTaskGraph = taskGraph.snapshot();

        executionPlan = new TornadoExecutionPlan(immutableTaskGraph);
        executionPlan.withDevice(device);
        executionPlan.withWarmUp();
        executionPlan.execute();
    }

    public void runTornado() {
        long start = System.nanoTime();
        executionPlan.execute();
        this.executionTime = System.nanoTime() - start;
    }

    @Override
    public void run() {
        this.threadName = Thread.currentThread().getName();
        Iterator<InternalRow> scanResults = this.iterator();

        long start = System.nanoTime();
        try {
            while (scanResults.hasNext()) {
                scanResults.next();
            }
        } catch (NoSuchElementException e) {

        }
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

    public String getThreadName() {
        return threadName;
    }
}
