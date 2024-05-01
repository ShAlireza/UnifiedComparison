package org.fdl.operators.sort;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeRow;
import org.apache.spark.sql.types.StructType;
import org.fdl.operators.Operator;
import org.jetbrains.annotations.NotNull;
import scala.Int;
import uk.ac.manchester.tornado.api.*;
import uk.ac.manchester.tornado.api.common.Access;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.runtime.TornadoRuntime;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import java.util.*;
import java.util.function.Consumer;

public class Sort extends Operator {
    private final ArrayList<UnsafeRow> inputs;
    private final StructType schema;
    private UnsafeExternalRowSorter sorter;
    private scala.collection.Iterator<InternalRow> sortedIterator;
    private boolean needToSort;
    private long executionTime;
    private boolean runCPU = true;
    private int groups = 128;
    private int items = 4;
    private TornadoExecutionPlan executionPlan;
    private final List<UnsafeRow> outputRow;

    public Sort(ArrayList<UnsafeRow> inputs, StructType schema, SortExec sorter) {
        this.inputs = inputs;
        this.schema = schema;
        this.needToSort = true;
        this.sorter = sorter.createSorter();
        this.runCPU = true;

        this.outputRow = new ArrayList<UnsafeRow>();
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

    public static void scan(KernelContext context, IntArray input, IntArray sum) {
        int[] temp = context.allocateIntLocalArray(4 * 128);
        int gid2 = context.globalIdx << 1;
        int group = context.groupIdx; // 0, 1, ..., 255
        int item = context.localIdx; // 0, 1, ..., 255
        int n = context.localGroupSizeX << 1; // 256 << 1

        // item = 0

        temp[2 * item] = input.get(gid2); // temp[0] = input[0] | temp[2] = input[2] | ... | temp[510] = input[510]
        temp[2 * item + 1] = input.get(gid2 + 1); // temp[1] = input[1] | temp[3] = input[3] | temp[511] = input[511]

        int decale = 1;

        // 256, 128, 64, 32, 16, 8, 4, 2, 1
        // item = 0, 1, 2, ......., 255: decale = 1 --> temp[1] += temp[0] | temp[3] += temp[2] | .... | temp[511] += temp[510]
        // item = 0, 1, 2, ......, 127: decale = 2 --> temp[3] += temp[1] | temp[7] += temp[5] | .... | temp[511] += temp[509]
        // item = 0, 1, 2, ....., 63: decale = 4 --> temp[7] += temp[3] | temp[15] += temp[11] | .... | temp[511] += temp[507]
        // item = 0, 1, 2, ...., 31: decale = 8 --> temp[15] += temp[7] | temp[31] += temp[23] | .... | temp[511] += temp[503]
        // item = 0, 1, 2, ..., 15: decale = 16 --> temp[31] += temp[15] | temp[63] += temp[47] | .... | temp[511] += temp[495]
        // item = 0, 1, 2, .., 7: decale = 32 --> temp[63] += temp[31] | temp[127] += temp[95] | .... | temp[511] += temp[479]
        // item = 0, 1, 2, 3: decale 64 --> temp[127] += temp[63] | temp[255] += temp[191] | .... | temp[511] += temp[447]
        // item = 0, 1: decale 128: --> temp[255] += temp[127] | temp[511] += temp[383]
        // item = 0: decale = 256 --> temp[511] += temp[255]
        for (int d = n >> 1; d > 0; d = d >> 1) {
            context.localBarrier();
            if (item < d) {
                int ai = decale * ((item << 1) + 1) - 1; // 0 | 1 | 3 | 7 | 15 | 31 | 63 | 127 | 255
                int bi = decale * ((item << 1) + 2) - 1; // 1 | 3 | 7 | 15 | 31 | 63 | 127 | 255 | 511
                temp[bi] += temp[ai]; // temp[1] += temp[0] | temp[3] += temp[1] | temp[7] += temp[3] ,,, | temp[511] += temp[255]
            }
            decale = decale << 1;
        }
        if (item == 0) {
            sum.set(group, temp[n - 1]); // sum[0] = temp[511]
            temp[n - 1] = 0; // temp[511] = 0
        }

        // temp[1] = temp[0] = 0

        // decale = 512
        // down sweep phase
        // n = 256 * 2 = 512
        // d = 1, 2, 4, 8, 16, 32, 64, 128, 256
        // item: 0: decale = 256 --> t = temp[255], temp[255] = temp[511], temp[511] += t
        // item: 0, 1: decale = 128 --> t = temp[127], temp[127] = temp[255], temp[255] += t | t = temp[383], temp[383] = temp[511], temp[511] += t
        // item: 0, 1, 2, 3: decale = 64 --> t = temp[63], temp[63] = temp[127], temp[127] += t | .... | t = temp[447], temp[447] = temp[511], temp[511] += t
        // item = 0, 1, 2, .., 7: decale = 32 --> t = temp[31], temp[31] = temp[63], temp[63] += t | .... | t = temp[479], temp[479] = temp[511], temp[511] += t
        // item = 0, 1, 2, ..., 15: decale = 16 --> t = temp[15], temp[15] = temp[31], temp[31] += t | .... | t = temp[495], temp[495] = temp[511], temp[511] += t
        // item = 0, 1, 2, ...., 31: decale = 8 --> t = temp[7], temp[7] = temp[15], temp[15] += t | .... | t = temp[503], temp[503] = temp[511]l, temp[511] += t
        // item = 0, 1, 2, ....., 63: decale = 4 --> t = temp[3], temp[3] = temp[7], temp[7] += t | ..... | t = temp[507], temp[507] = temp[511], temp[511] += t
        // item = 0, 1, 2, ......, 127: decale = 2 --> t = temp[1], temp[1] = temp[3], temp[3] += t | .... | t = temp[509], temp[509] = temp[511], temp[511] += t
        // item = 0, 1, 2, ......., 255: decale = 1 --> t = temp[0], temp[0] = temp[1], temp[1] += t | ... | t = temp[510], temp[510] = temp[511], temp[511] += t
        for (int d = 1; d < n; d = d << 1) {
            decale = decale >> 1;
            context.localBarrier();
            if (item < d) {
                int ai = decale * ((item << 1) + 1) - 1;
                int bi = decale * ((item << 1) + 2) - 1;
                int t = temp[ai];
                temp[ai] = temp[bi];
                temp[bi] += t;
            }
        }
        context.localBarrier();

        int index = item << 1;
        if (item == 0) {
            input.set(gid2, temp[index]); // input[0] = temp[0]
            input.set(gid2 + 1, temp[index + 1]); // input[1] = temp[1]
        }

        input.set(gid2, temp[index]); // input[0] = temp[0] gid = 0 -> thread 0 can set input[0]
        input.set(gid2 + 1, temp[index + 1]); // input[1] = temp[1]

//        if (context.globalIdx == 0) {
//            variable.set(0, input.get(0));
//            variable.set(1, input.get(1));
//            variable.set(2, temp[0]);
//            variable.set(3, temp[1]);
//        }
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

    public static void merge(KernelContext context, IntArray sum, IntArray histogram) {
        int s = sum.get(context.groupIdx);
        int gid2 = context.globalIdx << 1;

        histogram.set(gid2, histogram.get(gid2) + s);
        histogram.set(gid2 + 1, histogram.get(gid2 + 1) + s);
    }

    public void tornadoSetup() {
        int passes = 4;
        int baseSize = 512;
//        int baseSize = inputs.size();
        int rest = baseSize % (groups * items);
        int size = rest == 0 ? baseSize : (baseSize - rest + (groups * items));
        int sizeInBytes = Integer.SIZE / 8 * size;

        KernelContext context = new KernelContext();

        IntArray keysIn = new IntArray(size);
        IntArray keysOut = new IntArray(size);
        System.out.println("KeysOut size: " + keysOut.getSize());

        for (int i = 511; i >= 0; i--) {
            keysIn.set(511 - i, i);
        }
//        for (int i = 0; i < inputs.size(); i++) {
//            keysIn.set(i, (int)inputs.get(i).getLong(1));
//        }
//        for (int i = inputs.size(); i < size; i++) {
//            keysIn.set(i, Integer.MAX_VALUE);
//        }
//        for (int i = 0; i < 10; i++) {
//            System.out.println(keysIn.get(i));
//        }

        IntArray deviceHistograms = new IntArray(256 * groups * items);
        IntArray deviceSum = new IntArray(256);
        IntArray deviceTempSum = new IntArray(256);

        IntArray permutationIn = new IntArray(size);
        for (int i = 0; i < size; i++) {
            permutationIn.set(i, i);
        }
        IntArray permutationOut = new IntArray(size);

        WorkerGrid histogramWorker = new WorkerGrid1D(groups * items);
        histogramWorker.setLocalWork(items, 1, 1);

        int totalLocalScanItems = 256 * groups * items / 2;
        int localItems = totalLocalScanItems / 256;

        WorkerGrid scanWorker = new WorkerGrid1D(totalLocalScanItems);
        scanWorker.setLocalWork(localItems, 1, 1);

        totalLocalScanItems = 256 / 2;
        localItems = totalLocalScanItems;

        WorkerGrid scan2Worker = new WorkerGrid1D(totalLocalScanItems);
        scan2Worker.setLocalWork(localItems, 1, 1);

        totalLocalScanItems = 256 * groups * items / 2;
        localItems = totalLocalScanItems / 256;

        WorkerGrid mergeWorker = new WorkerGrid1D(totalLocalScanItems);
        mergeWorker.setLocalWork(localItems, 1, 1);

        WorkerGrid reorderWorker = new WorkerGrid1D(groups * items);
        reorderWorker.setLocalWork(items, 1, 1);


        passes = 4;
        IntArray variable = IntArray.fromElements(42, 42, 42, 42);
        for (int pass = 0; pass < passes; pass++) {
            GridScheduler histogramGridScheduler = new GridScheduler();
            GridScheduler scanGridScheduler = new GridScheduler();
            GridScheduler mergeGridScheduler = new GridScheduler();

            histogramGridScheduler.setWorkerGrid("s0.histogram-" + pass, histogramWorker);
            scanGridScheduler.setWorkerGrid("s1.scan-" + pass, scanWorker);
            scanGridScheduler.setWorkerGrid("s1.scan2-" + pass, scan2Worker);
            mergeGridScheduler.setWorkerGrid("s2.merge-" + pass, mergeWorker);
            mergeGridScheduler.setWorkerGrid("s2.reorder-" + pass, reorderWorker);
            TaskGraph histogramTaskGraph = new TaskGraph("s0")
                    .transferToDevice(DataTransferMode.FIRST_EXECUTION, keysIn, permutationIn)
                    .task("histogram-" + pass, Sort::histogram, context, keysIn, size, pass, deviceHistograms)
                    .transferToHost(DataTransferMode.FIRST_EXECUTION, deviceHistograms);


            TaskGraph scanTaskGraph = new TaskGraph("s1")
                    .transferToDevice(DataTransferMode.FIRST_EXECUTION, deviceHistograms)
                    .prebuiltTask("scan-" + pass,
                            "scan",
                            "/root/Ported-Spark/kernels/scan.cl",
                            new Object[] {deviceHistograms, deviceSum},
                            new Access[] {Access.READ_WRITE, Access.READ_WRITE},
                            TornadoRuntime.getTornadoRuntime().getBackend(0).getDevice(0),
                            new int[] {(int)scanWorker.getGlobalWork()[0]})
                    .prebuiltTask("scan2-" + pass,
                            "scan",
                            "/root/Ported-Spark/kernels/scan.cl",
                            new Object[] {deviceSum, deviceTempSum},
                            new Access[] {Access.READ_WRITE, Access.READ_WRITE},
                            TornadoRuntime.getTornadoRuntime().getBackend(0).getDevice(0),
                            new int[] {(int)scan2Worker.getGlobalWork()[0]})
                    .transferToHost(DataTransferMode.FIRST_EXECUTION, deviceHistograms, deviceSum);

            TaskGraph mergeTaskGraph = new TaskGraph("s2")
                    .transferToDevice(DataTransferMode.FIRST_EXECUTION, keysIn, permutationIn, deviceHistograms, deviceSum)
                    .prebuiltTask("merge-" + pass,
                            "merge",
                            "/root/Ported-Spark/kernels/merge.cl",
                            new Object[] {deviceSum, deviceHistograms},
                            new Access[] {Access.READ_WRITE, Access.READ_WRITE},
                            TornadoRuntime.getTornadoRuntime().getBackend(0).getDevice(0),
                            new int[] {(int)mergeWorker.getGlobalWork()[0]})
                    .task("reorder-" + pass, Sort::reorder, context, keysIn, permutationIn,
                            size, deviceHistograms, pass, keysOut, permutationOut)
                    .transferToHost(DataTransferMode.FIRST_EXECUTION, deviceHistograms, deviceSum, keysOut, permutationOut);

            TornadoExecutionPlan histogramExecutionPlan = new TornadoExecutionPlan(histogramTaskGraph.snapshot())
                    .withGridScheduler(histogramGridScheduler);
            TornadoExecutionPlan scanExecutionPlan = new TornadoExecutionPlan(scanTaskGraph.snapshot())
                    .withGridScheduler(scanGridScheduler);
            TornadoExecutionPlan mergeExecutionPlan = new TornadoExecutionPlan(mergeTaskGraph.snapshot())
                    .withGridScheduler(mergeGridScheduler);

            histogramExecutionPlan.withWarmUp();
            histogramExecutionPlan.execute();

            scanExecutionPlan.withWarmUp();
            scanExecutionPlan.execute();

            mergeExecutionPlan.withWarmUp();
            mergeExecutionPlan.execute();

            // Swap
            IntArray temp = keysIn;
            keysIn = keysOut;
            keysOut = temp;

            temp = permutationIn;
            permutationIn = permutationOut;
            permutationOut = temp;
        }


        // 10240
        System.out.println("Histograms");
        int sum = 0;
        for (int i = 0; i < deviceHistograms.getSize(); i++) {
            sum += deviceHistograms.get(i);
            System.out.println(deviceHistograms.get(i));
        }
//        System.out.println("Sum of all histograms: " + sum);
        System.out.println("----------- sum -------------");
        for (int i = 0; i < deviceSum.getSize(); i++) {
            System.out.println(deviceSum.get(i));
        }
        System.out.println("Permutations out");
        for (int i = 0; i < permutationOut.getSize(); i++) {
            System.out.println(permutationOut.get(i));
        }
        System.out.println("Keys out");
        for (int i = 0; i < keysOut.getSize(); i++) {
            System.out.println(keysOut.get(i));
        }

        System.out.println("Keys in");
        for (int i = 0; i < keysIn.getSize(); i++) {
            System.out.println(keysIn.get(i));
        }
//        System.out.println("variable: "  + variable.get(0) + ", " + variable.get(1) + ", " + variable.get(2) + ", " + variable.get(3));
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
//            System.out.println("Sort output row: " + sortOutputRow.getLong(1));
            this.outputRow.add(sortOutputRow.copy());

            // TODO: what is this?
//            if (this.shouldStop()) {
//                return;
//            }
        }
    }

    public List<UnsafeRow> getOutputRow() {
        return outputRow;
    }

    @NotNull
    @Override
    public Iterator<InternalRow> iterator() {
        return null;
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
        long startTime = System.nanoTime();
//        try {
//            this.processNext();
//        } catch (java.io.IOException e) {
//            e.printStackTrace();
//        }
        System.out.println("Before tornado");
        tornadoSetup();
        System.out.println("After tornado");
//        executionPlan.execute();

        this.executionTime = (System.nanoTime() - startTime);
    }

    public long getExecutionTime() {
        return executionTime;
    }
}
