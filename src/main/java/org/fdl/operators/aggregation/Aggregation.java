package org.fdl.operators.aggregation;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.Config;
import org.fdl.Utils;
import scala.Long;
import uk.ac.manchester.tornado.api.*;
import uk.ac.manchester.tornado.api.annotations.Parallel;
import uk.ac.manchester.tornado.api.annotations.Reduce;
import uk.ac.manchester.tornado.api.common.Access;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.enums.TornadoDeviceType;
import uk.ac.manchester.tornado.api.enums.TornadoVMBackendType;
import uk.ac.manchester.tornado.api.exceptions.TornadoExecutionPlanException;
import uk.ac.manchester.tornado.api.runtime.TornadoRuntime;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

import java.util.List;

public class Aggregation {

    private final List<InternalRow> listInput;
    private final int key;
    private final boolean runCPU;
    private long executionTime;
    private TornadoExecutionPlan executionPlan;
    private LongArray result;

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
        LongArray input = new LongArray(this.listInput.size());

        TornadoDevice device = getDevice();

        for (int i = 0; i < this.listInput.size(); i++) {
            input.set(i, this.listInput.get(i).getInt(0));
        }

//        int localGroupSizeX = (int) device.getDeviceMaxWorkgroupDimensions()[0];

        GridScheduler gridScheduler = new GridScheduler();

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.FIRST_EXECUTION, input);

        LongArray result;
        if (this.runCPU) {
            int localGroupSizeX = 2048 + 1024;
            input = Utils.padding(input, localGroupSizeX, 0);

            System.out.println("New padded size: " + input.getSize());
            System.out.println("Max threads: " + localGroupSizeX);
            System.out.println("Number of workgroups: " + input.getSize() / localGroupSizeX);
            result = new LongArray(input.getSize() / localGroupSizeX);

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
            result = new LongArray(1);

            taskGraph = taskGraph
                .task("t0", Aggregation::sum, input, result);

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
        long start = System.nanoTime();
        executionPlan.execute();
        executionTime = System.nanoTime() - start;

        long total = 0;
        for (int i = 0; i < result.getSize(); i++) {
            total += result.get(i);
        }

        System.out.println("Result: " + total);
        this.validate(total);
    }

    private void validate(long generatedResult) {
        long tempResult = 0;
        for (int i = 0; i < this.listInput.size(); i++) {
           tempResult += this.listInput.get(i).getInt(0);
        }

        if (tempResult == generatedResult) {
            System.out.println(generatedResult + " == " + tempResult);
        } else {
            System.out.println(generatedResult + " != " + tempResult);
        }
    }

    private TornadoDevice getDevice() {
        TornadoDevice device = null;
        TornadoDeviceType deviceType = this.runCPU ? TornadoDeviceType.CPU : TornadoDeviceType.GPU;
        System.out.println("runCPU: " + this.runCPU);
        System.out.println(deviceType);
        try {
            device = Utils.getDevice(
                    TornadoRuntime.getTornadoRuntime(),
                    TornadoVMBackendType.OPENCL,
                    deviceType
            );
        } catch (Exception e) {
            e.printStackTrace();
            System.exit(1);
        }
        System.out.println("---- Device Info ----");
        System.out.println("Device Name: " + device.getDeviceName());
        System.out.println("Device Type: " + device.getDeviceType());

        return device;
    }

    public long getExecutionTime() {
        return executionTime;
    }
}
