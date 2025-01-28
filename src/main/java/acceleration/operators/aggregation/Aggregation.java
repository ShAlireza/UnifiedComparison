package acceleration.operators.aggregation;

import acceleration.Config;
import acceleration.Utils;
import acceleration.operators.Operator;
import org.apache.spark.sql.catalyst.InternalRow;
import org.jetbrains.annotations.NotNull;
import uk.ac.manchester.tornado.api.*;
import uk.ac.manchester.tornado.api.annotations.Parallel;
import uk.ac.manchester.tornado.api.annotations.Reduce;
import uk.ac.manchester.tornado.api.common.Access;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.exceptions.TornadoExecutionPlanException;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

import java.util.Iterator;
import java.util.List;

public class Aggregation extends Operator {

    private final List<InternalRow> listInput;
    private final int key;
    private long executionTime;
    private TornadoExecutionPlan executionPlan;
    private LongArray result;
    private long tornadoDataGenerationTime;
    private long finalResult;

    public Aggregation(List<InternalRow> listInput, int key, boolean runCPU) {
        this.listInput = listInput;
        this.key = key;
        this.runCPU = runCPU;

        this.tornadoSetup();
    }

    public static void sum(LongArray input, @Reduce LongArray result) {
        for (@Parallel int i = 0; i < input.getSize(); i++) {
            result.set(0, result.get(0) + input.get(i));
        }
    }

    private void tornadoSetup() {
        long start = System.nanoTime();

        LongArray input = new LongArray(this.listInput.size());

        TornadoDevice device = getDevice();

        for (int i = 0; i < this.listInput.size(); i++) {
            input.set(i, this.listInput.get(i).getInt(this.key));
        }

//        int localGroupSizeX = (int) device.getDeviceMaxWorkgroupDimensions()[0];

        GridScheduler gridScheduler = new GridScheduler();

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.FIRST_EXECUTION, input);

        LongArray result;
        if (this.runCPU) {
            int localGroupSizeX = 128;
            input = Utils.padding(input, localGroupSizeX, 0);

            System.out.println("New padded size: " + input.getSize());
            System.out.println("Max threads: " + localGroupSizeX);
            System.out.println("Number of workgroups: " + input.getSize() / localGroupSizeX);
            result = new LongArray(input.getSize() / localGroupSizeX);

            this.tornadoDataGenerationTime = System.nanoTime() - start;

            WorkerGrid workerGrid = new WorkerGrid1D(input.getSize());
            workerGrid.setLocalWork(localGroupSizeX, 1, 1);

            gridScheduler.setWorkerGrid("s0.t0", workerGrid);

            taskGraph = taskGraph
                    .prebuiltTask("t0",
                            "reductionSum",
                            Config.getInstance().getKernelsDir() + "/aggregation.cl",
                            new Object[]{input, result},
                            new Access[]{Access.READ_WRITE, Access.READ_WRITE},
                            device,
                            new int[]{input.getSize()});

        } else {
            int localGroupSizeX = 2048;
            input = Utils.padding(input, localGroupSizeX, 0);

            System.out.println("New padded size: " + input.getSize());
            System.out.println("Max threads: " + localGroupSizeX);
            System.out.println("Number of workgroups: " + input.getSize() / localGroupSizeX);
            result = new LongArray(input.getSize() / localGroupSizeX);

            this.tornadoDataGenerationTime = System.nanoTime() - start;

            WorkerGrid workerGrid = new WorkerGrid1D(input.getSize());
            workerGrid.setLocalWork(localGroupSizeX, 1, 1);

            gridScheduler.setWorkerGrid("s0.t0", workerGrid);

            taskGraph = taskGraph
                    .prebuiltTask("t0",
                            "reductionSum",
                            Config.getInstance().getKernelsDir() + "/aggregation.cl",
                            new Object[]{input, result},
                            new Access[]{Access.READ_WRITE, Access.READ_WRITE},
                            device,
                            new int[]{input.getSize()});

            // result = new LongArray(1);
            // this.tornadoDataGenerationTime = System.nanoTime() - start;
            //
            //
            // taskGraph = taskGraph
            //     .task("t0", Aggregation::sum, input, result);

        }
        taskGraph = taskGraph.transferToHost(DataTransferMode.FIRST_EXECUTION, result);

        try (
                TornadoExecutionPlan tempExecutionPlan = new TornadoExecutionPlan(
                        taskGraph.snapshot()
                ).withDevice(device).withGridScheduler(gridScheduler)
        ) {
            this.executionPlan = tempExecutionPlan;
        } catch (TornadoExecutionPlanException e) {
            e.printStackTrace();
        }

        this.executionPlan.withWarmUp();
        this.result = result;
    }

    public void run() {
        this.finalResult = 0;

        long start = System.nanoTime();
        executionPlan.execute();
        for (int i = 0; i < result.getSize(); i++) {
            this.finalResult += result.get(i);
            System.out.println("Result: " + result.get(i));
        }
        executionTime = System.nanoTime() - start;
    }

    public void validate() {
        long tempResult = 0;

        for (InternalRow internalRow : this.listInput) {
            tempResult += internalRow.getInt(this.key);
        }

        if (tempResult == this.finalResult) {
            System.out.println(this.finalResult + " == " + tempResult);
        } else {
            System.out.println(this.finalResult + " != " + tempResult);
        }
    }

    public long getExecutionTime() {
        return executionTime;
    }

    public long getTornadoDataGenerationTime() {
        return tornadoDataGenerationTime;
    }

    @NotNull
    @Override
    public Iterator<InternalRow> iterator() {
        return null;
    }
}
