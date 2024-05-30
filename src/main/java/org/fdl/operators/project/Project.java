package org.fdl.operators.project;

import jdk.jshell.execution.Util;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.StructType;
import org.fdl.Utils;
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
    final private List<InternalRow> listInput;
    final private StructType schema;
    private int projectResultIndex;
    final private int rowSize;
    final private int projectStartIndex;
    final private int projectSize;
    private boolean runCPU;
    private long executionTime;
    private long tornadoDataGenerationTime;
    private TornadoExecutionPlan executionPlan;
    private ByteArray output;

    public Project(
            List<InternalRow> listInput,
            StructType schema,
            int rowSize,
            int projectStartIndex,
            int projectSize,
            boolean runCPU) {
        this.listInput = listInput;
        this.schema = schema;
        this.runCPU = runCPU;
        this.rowSize = rowSize;
        this.projectStartIndex = projectStartIndex;
        this.projectSize = projectSize;
        this.tornadoSetup();
    }

    public static void tornadoProject(ByteArray table, ByteArray output, int rowsCount, int rowSize,
                                      int projectStartIndex, int projectSize) {
        for (@Parallel int i = 0; i < rowsCount; i++) {
            for (int j = 0; j < projectSize; j++) {
                output.set(i * projectSize + j, table.get(i * rowSize + projectStartIndex + j));
            }
        }
    }

    public void tornadoSetup() {

        byte[] tableBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(
                        this.listInput,
                        this.schema,
                        0
                )
        );

        System.out.println("first two rows");
        for (int i = 0; i < 8 * 2; i++) {
            if (i % 8 == 0)
                System.out.println("Row starts");
            System.out.println(tableBytes[i]);
        }
        ByteArray table = ByteArray.fromArray(tableBytes);
        ByteArray output = new ByteArray(projectSize * listInput.size());

        TornadoDevice device = TornadoRuntime.getTornadoRuntime().getBackend(0).getDevice(0);
        if (this.runCPU) {
            device = TornadoRuntime.getTornadoRuntime().getBackend(0).getDevice(0);
        }

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, table)
                .task("t0", Project::tornadoProject, table, output, listInput.size(), rowSize,
                        projectStartIndex, projectSize)
                .transferToHost(DataTransferMode.EVERY_EXECUTION, output);


        ImmutableTaskGraph immutableTaskGraph = taskGraph.snapshot();

        executionPlan = new TornadoExecutionPlan(immutableTaskGraph);
        executionPlan.withDevice(device);
        executionPlan.withWarmUp();

        this.output = output;
    }

    @Override
    public void run() {
        long start = System.nanoTime();
        executionPlan.execute();
        this.executionTime = System.nanoTime() - start;
    }

   public void validate() {
       System.out.println("First 10 projected rows: ");
       byte[] bytes = new byte[projectSize];

       for (int i = 0; i < 10; i++) {
           for (int j = 0; j < projectSize; j++) {
               bytes[j] = output.get(i * projectSize + j);
           }
           ByteBuffer wrapped = ByteBuffer.wrap(bytes); // big-endian by default
           long num = wrapped.getLong(); // 1
           System.out.println(num);
       }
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
