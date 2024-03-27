package org.fdl.operators.project;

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

import java.nio.ByteBuffer;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

public class Project extends Operator {
    private List<InternalRow> listInput;
    private int projectResultIndex;
    final private byte[] tableBytes;
    final private int rowSize;
    private boolean runCPU = false;
    private long executionTime;
    private long tornadoDataGenerationTime;
    private TornadoExecutionPlan executionPlan;

    public Project(List<InternalRow> listInput, byte[] tableBytes, int rowSize, boolean runCPU) {
        this.listInput = listInput;
        this.runCPU = runCPU;
        this.tableBytes = tableBytes;
        this.rowSize = rowSize;
        if (!runCPU) {
            this.tornadoSetup();
        }
    }

    public static void tornadoProject(ByteArray table, ByteArray output, int rowsCount, int rowSize) {
        for (@Parallel int i = 0; i < rowsCount; i++) {
//            byte[] row = new byte[rowSize];
            for (int j = 0; j < 4; j++) {
//               row[j] = table.get(i * rowSize + j);
                output.set(i * 4 + j, table.get(i * rowSize + rowSize));
            }
//            for (int j = 0; j < rowSize; j++) {
//            }

        }
    }

    public void tornadoSetup() {
        ByteArray table = ByteArray.fromArray(this.tableBytes);
        ByteArray output = new ByteArray(4 * listInput.size());
        IntArray orderKeys = new IntArray(listInput.size());

//        for (int i = 0; i < listInput.size(); i++) {
//            orderKeys.set(i, listInput.get(i).getInt(0));
//        }

        TornadoDevice device = TornadoRuntime.getTornadoRuntime().getDriver(0).getDevice(0);
        if (this.runCPU) {
            device = TornadoRuntime.getTornadoRuntime().getDriver(0).getDevice(1);
        }

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, table)
                .task("t0", Project::tornadoProject, table, output, listInput.size(), rowSize)
                .transferToHost(DataTransferMode.EVERY_EXECUTION, output);

        byte[] bytes = new byte[4];
        bytes[0] = output.get(0);
        bytes[1] = output.get(1);
        bytes[2] = output.get(2);
        bytes[3] = output.get(3);
        ByteBuffer wrapped = ByteBuffer.wrap(bytes); // big-endian by default
        int num = wrapped.getInt(); // 1
        System.out.println("First projected row: " + num);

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
        this.projectResultIndex = 0;
        return new ProjectIterator();
    }

    private class ProjectIterator implements Iterator<InternalRow> {

        @Override
        public boolean hasNext() {
            return projectResultIndex < listInput.size();
        }

        @Override
        public InternalRow next() throws NoSuchElementException {
            if (projectResultIndex < listInput.size()) {
                return listInput.get(projectResultIndex++);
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
