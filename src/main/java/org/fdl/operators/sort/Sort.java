package org.fdl.operators.sort;

import org.apache.arrow.flatbuf.Int;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeRow;
import org.apache.spark.sql.types.StructType;
import org.checkerframework.checker.units.qual.A;
import org.fdl.Utils;
import org.fdl.operators.Operator;
import org.jetbrains.annotations.NotNull;
import uk.ac.manchester.tornado.api.*;
import uk.ac.manchester.tornado.api.common.Access;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.enums.ProfilerMode;
import uk.ac.manchester.tornado.api.enums.TornadoDeviceType;
import uk.ac.manchester.tornado.api.enums.TornadoVMBackendType;
import uk.ac.manchester.tornado.api.exceptions.TornadoAPIException;
import uk.ac.manchester.tornado.api.exceptions.TornadoExecutionPlanException;
import uk.ac.manchester.tornado.api.runtime.TornadoRuntime;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import java.util.*;
import java.util.function.Consumer;

public class Sort extends Operator {
    private final List<UnsafeRow> inputs;
    private final StructType schema;
    private UnsafeExternalRowSorter sorter;
    private scala.collection.Iterator<InternalRow> sortedIterator;
    private boolean needToSort;
    private long executionTime;
    private boolean runCPU;
    private int groups;
    private int items;
    private TornadoExecutionPlan executionPlan;
    private final List<UnsafeRow> outputRow;
    private short bits;
    private short totalBits;
    private short histosplit;
    private int radix;
    private int sortResultIndex;
    private IntArray finalPermutation;

    public Sort(List<UnsafeRow> inputs, StructType schema, SortExec sorter, boolean runCPU) {
        this.inputs = inputs;
        this.schema = schema;
        this.needToSort = true;
        this.sorter = sorter.createSorter();
        this.runCPU = runCPU;
        this.outputRow = new ArrayList<>();

        this.bits = 8;
        this.totalBits = 32;
        this.histosplit = 256;
        this.radix = 1 << this.bits;

        this.groups = 128;
        this.items = 4;
        this.sortResultIndex = 0;
    }

    public static void histogram(KernelContext context, IntArray keys, int length, int pass, IntArray globalHistograms) {
        int[] localHistograms = context.allocateIntLocalArray(256 * 4);

        int group = context.groupIdx;
        int item = context.localIdx;
        int i_g = context.globalIdx;

        for (int i = 0; i < 256; i++) {
            localHistograms[i * 4 + item] = 0;
        }
        context.localBarrier();

        int size = length / (128 * 4);
        int start = i_g * size;

        for (int i = start; i < start + size; i++) {
            int key = keys.get(i);
            int digit = ((key >> (pass * 8)) & (256 - 1));
            localHistograms[digit * 4 + item] += 1;
        }
        context.localBarrier();

        for (int i = 0; i < 256; i++) {
            globalHistograms.set(i * 128 * 4 + 4 * group + item, localHistograms[i * 4 + item]);
        }
    }

    public static void reorder(KernelContext context, IntArray keysIn, IntArray permutationIn, int length,
                               IntArray histograms, int pass, IntArray keysOut, IntArray permutationOut) {
        int[] localHistograms = context.allocateIntLocalArray(256 * 4);

        // 4 * 128
        int item = context.localIdx;
        int group = context.groupIdx;

        int size = length / (128 * 4);
        int start = context.globalIdx * size;

        for (int i = 0; i < 256; ++i) {
            localHistograms[i * 4 + item] = histograms.get(i * 128 * 4 + 4 * group + item);
        }
        context.localBarrier();

        for (int i = start; i < start + size; i++) {
            int key = keysIn.get(i);
            int digit = ((key >> (pass * 8)) & (256 - 1));
            int newPosition = localHistograms[digit * 4 + item];

            localHistograms[digit * 4 + item] = newPosition + 1;

            keysOut.set(newPosition, key);
            permutationOut.set(newPosition, permutationIn.get(i));
        }
    }

    public void tornadoSetup() {
        int passes = this.totalBits / this.bits;
        int baseSize = inputs.size();
        int rest = baseSize % (groups * items);
        int size = rest == 0 ? baseSize : (baseSize - rest + (groups * items));

        KernelContext context = new KernelContext();

        IntArray keysIn = new IntArray(size);
        IntArray keysOut = new IntArray(size);
        System.out.println("Total number of keys before padding: " + baseSize);
        System.out.println("Total number of keys after padding: " + size);

        for (int i = 0; i < inputs.size(); i++) {
            keysIn.set(i, (int) inputs.get(i).getLong(1));
        }
        for (int i = inputs.size(); i < size; i++) {
            keysIn.set(i, Integer.MAX_VALUE);
        }

        IntArray deviceHistograms = new IntArray(this.radix * this.groups * this.items);
        IntArray deviceSum = new IntArray(this.histosplit);
        IntArray deviceTempSum = new IntArray(this.histosplit);

        IntArray permutationIn = new IntArray(size);
        for (int i = 0; i < size; i++) {
            permutationIn.set(i, i);
        }
        IntArray permutationOut = new IntArray(size);

        WorkerGrid histogramWorker = new WorkerGrid1D(this.groups * this.items);
        histogramWorker.setLocalWork(this.items, 1, 1);

        int totalLocalScanItems = this.radix * this.groups * this.items / 2;
        int localItems = totalLocalScanItems / this.histosplit;

        WorkerGrid scanWorker = new WorkerGrid1D(totalLocalScanItems);
        scanWorker.setLocalWork(localItems, 1, 1);

        totalLocalScanItems = this.histosplit / 2;
        localItems = totalLocalScanItems;

        WorkerGrid scan2Worker = new WorkerGrid1D(totalLocalScanItems);
        scan2Worker.setLocalWork(localItems, 1, 1);

        totalLocalScanItems = this.radix * this.groups * this.items / 2;
        localItems = totalLocalScanItems / this.histosplit;

        WorkerGrid mergeWorker = new WorkerGrid1D(totalLocalScanItems);
        mergeWorker.setLocalWork(localItems, 1, 1);

        WorkerGrid reorderWorker = new WorkerGrid1D(this.groups * this.items);
        reorderWorker.setLocalWork(this.items, 1, 1);

        long totalKernelTime = 0;

        for (int pass = 0; pass < passes; pass++) {
            GridScheduler gridScheduler = new GridScheduler();

            GridScheduler histogramGridScheduler = new GridScheduler();
            GridScheduler scanGridScheduler = new GridScheduler();
            GridScheduler mergeGridScheduler = new GridScheduler();
            GridScheduler reorderGridScheduler = new GridScheduler();

//            histogramGridScheduler.setWorkerGrid("s0.histogram-" + pass, histogramWorker);
//            scanGridScheduler.setWorkerGrid("s1.scan-" + pass, scanWorker);
//            scanGridScheduler.setWorkerGrid("s1.scan2-" + pass, scan2Worker);
//            mergeGridScheduler.setWorkerGrid("s2.merge-" + pass, mergeWorker);
//            mergeGridScheduler.setWorkerGrid("s2.reorder-" + pass, reorderWorker);
//            reorderGridScheduler.setWorkerGrid("s3.reorder-" + pass, reorderWorker);


            gridScheduler.setWorkerGrid("s0.histogram-" + pass, histogramWorker);
//            gridScheduler.setWorkerGrid("s0.scan-" + pass, scanWorker);
//            gridScheduler.setWorkerGrid("s0.scan2-" + pass, scan2Worker);
//            gridScheduler.setWorkerGrid("s0.merge-" + pass, mergeWorker);
//            mergeGridScheduler.setWorkerGrid("s2.reorder-" + pass, reorderWorker);
//            gridScheduler.setWorkerGrid("s0.reorder-" + pass, reorderWorker);

            TornadoDevice device = null;
            try {
                device = Utils.getDevice(
                        TornadoRuntime.getTornadoRuntime(),
                        TornadoVMBackendType.OPENCL,
                        TornadoDeviceType.GPU
                );
            } catch (Exception e) {
                e.printStackTrace();
            }

            if (this.runCPU) {
                try {
                    device = Utils.getDevice(
                            TornadoRuntime.getTornadoRuntime(),
                            TornadoVMBackendType.OPENCL,
                            TornadoDeviceType.CPU
                    );
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }

            IntArray sizeArray = IntArray.fromElements(size);
            IntArray passArray = IntArray.fromElements(pass);
            System.out.println("Size and Pass:");
            System.out.println(sizeArray.get(0) + "     " + passArray.get(0));

            TaskGraph histogramTaskGraph = new TaskGraph("s0")
                    .transferToDevice(DataTransferMode.FIRST_EXECUTION, keysIn, permutationIn, sizeArray, passArray)
                    .prebuiltTask("histogram-" + pass,
                            "histogram",
                            "/root/Ported-Spark/kernels/histogram.cl",
                            new Object[]{keysIn, sizeArray, passArray, deviceHistograms},
                            new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                            device,
                            new int[]{(int) histogramWorker.getGlobalWork()[0]})
//                    .task("histogram-" + pass, Sort::histogram, context, keysIn, size, pass, deviceHistograms)
//                    .transferToHost(DataTransferMode.FIRST_EXECUTION, deviceHistograms);


//            TaskGraph scanTaskGraph = new TaskGraph("s1")
//                    .transferToDevice(DataTransferMode.FIRST_EXECUTION, deviceHistograms)
//                    .prebuiltTask("scan-" + pass,
//                            "scan",
//                            "/root/Ported-Spark/kernels/scan.cl",
//                            new Object[]{deviceHistograms, deviceSum},
//                            new Access[]{Access.READ_WRITE, Access.READ_WRITE},
//                            device,
//                            new int[]{(int) scanWorker.getGlobalWork()[0]})
//                    .prebuiltTask("scan2-" + pass,
//                            "scan",
//                            "/root/Ported-Spark/kernels/scan.cl",
//                            new Object[]{deviceSum, deviceTempSum},
//                            new Access[]{Access.READ_WRITE, Access.READ_WRITE},
//                            device,
//                            new int[]{(int) scan2Worker.getGlobalWork()[0]})
//                    .transferToHost(DataTransferMode.FIRST_EXECUTION, deviceHistograms, deviceSum);

//            TaskGraph mergeTaskGraph = new TaskGraph("s2")
//                    .transferToDevice(DataTransferMode.FIRST_EXECUTION, deviceHistograms, deviceSum)
//                    .prebuiltTask("merge-" + pass,
//                            "merge",
//                            "/root/Ported-Spark/kernels/merge.cl",
//                            new Object[]{deviceSum, deviceHistograms},
//                            new Access[]{Access.READ_WRITE, Access.READ_WRITE},
//                            device,
//                            new int[]{(int) mergeWorker.getGlobalWork()[0]})
//                    .prebuiltTask("reorder-" + pass,
//                            "reorder",
//                            "/root/Ported-Spark/kernels/reorder.cl",
//                            new Object[]{keysIn, permutationIn, sizeArray, deviceHistograms, passArray, keysOut, permutationOut},
//                            new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
//                            device,
//                            new int[]{(int) reorderWorker.getGlobalWork()[0]})
//                    .task("reorder-" + pass, Sort::reorder, context, keysIn, permutationIn,
//                            size, deviceHistograms, pass, keysOut, permutationOut)
//                    .transferToHost(DataTransferMode.FIRST_EXECUTION, deviceHistograms, deviceSum);

//            TaskGraph reorderTaskGraph = new TaskGraph("s3")
//                    .transferToDevice(DataTransferMode.FIRST_EXECUTION, keysIn, permutationIn, deviceHistograms, deviceSum, sizeArray, passArray)
//                    .prebuiltTask("reorder-" + pass,
//                            "reorder",
//                            "/root/Ported-Spark/kernels/reorder.cl",
//                            new Object[]{keysIn, permutationIn, sizeArray, deviceHistograms, passArray, keysOut, permutationOut},
//                            new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
//                            device,
//                            new int[]{(int) reorderWorker.getGlobalWork()[0]})
                    .transferToHost(DataTransferMode.FIRST_EXECUTION, deviceHistograms, deviceSum, keysOut, permutationOut);

//            TornadoExecutionPlan histogramExecutionPlan = new TornadoExecutionPlan(histogramTaskGraph.snapshot())
//                    .withGridScheduler(histogramGridScheduler);
//            TornadoExecutionPlan scanExecutionPlan = new TornadoExecutionPlan(scanTaskGraph.snapshot())
//                    .withGridScheduler(scanGridScheduler);
//            TornadoExecutionPlan mergeExecutionPlan = new TornadoExecutionPlan(mergeTaskGraph.snapshot())
//                    .withGridScheduler(mergeGridScheduler);

            HashMap<String, GridScheduler> gridSchedulersMap = new HashMap<>();
            gridSchedulersMap.put("s0", histogramGridScheduler);
            gridSchedulersMap.put("s1", scanGridScheduler);
            gridSchedulersMap.put("s2", mergeGridScheduler);
            gridSchedulersMap.put("s3", reorderGridScheduler);

            try (
                    TornadoExecutionPlan globalExecutionPlan = new TornadoExecutionPlan(
                            histogramTaskGraph.snapshot()
//                            scanTaskGraph.snapshot(),
//                            mergeTaskGraph.snapshot(),
//                            reorderTaskGraph.snapshot()
                    ).withGridScheduler(gridScheduler)
                            .withProfiler(ProfilerMode.CONSOLE)
                            .withDevice(device);
            ) {
                long startTime = System.nanoTime();
                globalExecutionPlan.withWarmUp();
                TornadoExecutionResult result = globalExecutionPlan.execute();

                totalKernelTime += result.getProfilerResult().getDeviceKernelTime();
                executionTime += System.nanoTime() - startTime;
            } catch (TornadoExecutionPlanException e) {
                e.printStackTrace();
            }

//            histogramExecutionPlan.withWarmUp();
//            histogramExecutionPlan.execute();

//            scanExecutionPlan.withWarmUp();
//            scanExecutionPlan.execute();

//            mergeExecutionPlan.withWarmUp();
//            mergeExecutionPlan.execute();

            // Swap
            IntArray temp = keysIn;
            keysIn = keysOut;
            keysOut = temp;

            temp = permutationIn;
            permutationIn = permutationOut;
            permutationOut = temp;
            System.out.println("Histograms, pass: " + pass);
            for (int i = 0; i < deviceHistograms.getSize(); i++) {
                System.out.println(deviceHistograms.get(i));
            }
        }


//        System.out.println("Histograms");
//        for (int i = 0; i < deviceHistograms.getSize(); i++) {
//            System.out.println(deviceHistograms.get(i));
//        }
//        System.out.println("Sum");
//        for (int i = 0; i < deviceSum.getSize(); i++) {
//            System.out.println(deviceSum.get(i));
//        }
//        System.out.println("Permutations out");
//        for (int i = 0; i < permutationOut.getSize(); i++) {
//            System.out.println(permutationOut.get(i));
//        }
        System.out.println("Keys out");
        for (int i = 0; i < keysOut.getSize(); i++) {
            System.out.println(keysOut.get(i));
        }

        this.finalPermutation = permutationOut;

        boolean isSorted = this.isSorted(keysOut.toHeapArray());
        if (isSorted)
            System.out.println("Input successfully sorted!");
        else
            System.out.println("Sort failed!");

        System.out.println("Total Kernel Time: " + totalKernelTime);
    }


    private void addToSorter() {
        for (UnsafeRow inputAdapterRow : this.inputs) {
            try {
                sorter.insertRow(inputAdapterRow);
            } catch (Exception e) {
                throw new RuntimeException("Error while adding row to sorter", e);
            }
        }

    }

    protected void processNext() throws java.io.IOException {
        if (this.needToSort) {
            this.addToSorter();
            sortedIterator = this.sorter.sort();
            this.needToSort = false;
        }

        while (this.sortedIterator.hasNext()) {
            UnsafeRow sortOutputRow = (UnsafeRow) this.sortedIterator.next();
            this.outputRow.add(sortOutputRow.copy());
        }
    }

    public List<UnsafeRow> getOutputRow() {
        return outputRow;
    }

    @Override
    public void forEach(Consumer<? super InternalRow> action) {
        super.forEach(action);
    }

    @Override
    public Spliterator<InternalRow> spliterator() {
        return super.spliterator();
    }

    @Override
    public void run() {
        tornadoSetup();
    }

    public long getExecutionTime() {
        return executionTime;
    }

    public boolean isSorted(int[] values) {
        for (int i = 1; i < values.length; i++) {
            if (values[i] < values[i - 1]) {
                return false;
            }
        }
        return true;
    }

    public List<InternalRow> getMaterializedResult() {
        Iterator<InternalRow> results = this.iterator();
        ArrayList<InternalRow> listResults = new ArrayList<>();
        try {
            while (results.hasNext()) {
                listResults.add(results.next());
            }
        } catch (NoSuchElementException exception) {
            System.out.println(exception.getMessage());
        }

        return listResults;
    }

    @Override
    public @NotNull Iterator<InternalRow> iterator() {
        this.sortResultIndex = 0;
        return new Sort.SortIterator();
    }

    private class SortIterator implements Iterator<InternalRow> {
        @Override
        public boolean hasNext() {
            return sortResultIndex < inputs.size();
        }

        @Override
        public InternalRow next() {
            if (sortResultIndex < inputs.size()) {
                return inputs.get(finalPermutation.get(sortResultIndex++));
            }
            throw new NoSuchElementException("from sort operator");
        }
    }
}
