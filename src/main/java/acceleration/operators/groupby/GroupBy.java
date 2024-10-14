package acceleration.operators.groupby;

import acceleration.Config;
import acceleration.operators.Operator;
import org.apache.spark.sql.catalyst.InternalRow;
import org.jetbrains.annotations.NotNull;
import uk.ac.manchester.tornado.api.*;
import uk.ac.manchester.tornado.api.annotations.Parallel;
import uk.ac.manchester.tornado.api.annotations.Reduce;
import uk.ac.manchester.tornado.api.common.Access;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

import java.util.Iterator;
import java.util.List;

public class GroupBy extends Operator {

    private final List<InternalRow> listInput;
    private final int key;
    private long executionTime = 0;
    private long tornadoDataGenerationTime = 0;
    private TornadoExecutionPlan executionPlan;

    private LongArray reduceGroupByResults;

    public GroupBy(List<InternalRow> listInput, int key, boolean runCPU) {
        this.listInput = listInput;
        this.key = key;
        this.runCPU = runCPU;
        this.tornadoSetup();
    }

    @Override
    public void run() {
        long start = System.nanoTime();
        this.executionPlan.execute();
        executionTime = System.nanoTime() - start;
    }

    public void tornadoSetup() {
        IntArray inputs = new IntArray(this.listInput.size());

        LongArray reduceGroupByResults = new LongArray(100001);

        long start = System.nanoTime();
        for (int i = 0; i < listInput.size(); i++) {
            inputs.set(i, listInput.get(i).getInt(this.key));
        }

        long end = System.nanoTime();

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
