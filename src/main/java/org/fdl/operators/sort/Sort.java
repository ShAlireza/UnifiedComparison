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
        int group = context.groupIdx;
        int item = context.localIdx;
        int n = context.localGroupSizeX << 1;

        temp[2 * item] = input.get(gid2);
        temp[2 * item + 1] = input.get(gid2 + 1);

        int decale = 1;

        for (int d = n >> 1; d > 0; d = d >> 1) {
            context.localBarrier();
            if (item < d) {
                int ai = decale * ((item << 1) + 1) - 1;
                int bi = decale * ((item << 1) + 2) - 1;
                temp[bi] += temp[ai];
            }
            decale = decale << 1;
        }

        if (item == 0) {
            sum.set(group, temp[n - 1]);
            temp[n - 1] = 0;
        }

        // down sweep phase
        // n = 4 * 2 = 8
        for (int d = 1; d < n; d = d << 1) {
            decale = decale >> 1;
            context.localBarrier();
            if (item < d) {
                int ai = decale * ((item << 1) + 1) - 1; // 3
                int bi = decale * ((item << 1) + 2) - 1; // 7
                int t = temp[ai]; // t = temp[3]
                temp[ai] = temp[bi]; // temp[3] = temp[7]
                temp[bi] += t; // temp[7] += t
            }
        }
        context.localBarrier();

        int index = item << 1;
        if (item == 0) {
            input.set(gid2, temp[index]);
            input.set(gid2 + 1, temp[index + 1]);
        }
        input.set(gid2, temp[index]);
        input.set(gid2 + 1, temp[index + 1]);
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
        int rest = baseSize % (groups * items);
        int size = rest == 0 ? baseSize : (baseSize - rest + (groups * items));
        int sizeInBytes = Integer.SIZE / 8 * size;

        KernelContext context = new KernelContext();

        IntArray keysIn = new IntArray(size);
        IntArray keysOut = new IntArray(size);
        System.out.println("KeysOut size: " + keysOut.getSize());

        for (int i = 511; i >= 0 ; i--) {
            keysIn.set(511 - i, i);
        }
//        for (int i = inputs.size(); i < size; i++) {
//            keysIn.set(i, Integer.MAX_VALUE);
//        }
        for (int i = 0; i < 10; i++) {
            System.out.println(keysIn.get(i));
        }

        IntArray deviceHistograms = new IntArray(256 * groups * items);
        IntArray deviceSum = new IntArray(256);
        IntArray deviceTempSum = new IntArray(256);

        IntArray permutationIn = new IntArray(size);
        for (int i = 0; i < size; i++) {
            permutationIn.set(i, i);
        }
        IntArray permutationOut = new IntArray(size);

        GridScheduler gridScheduler = new GridScheduler();

        WorkerGrid histogramWorker = new WorkerGrid1D(groups * items);
        histogramWorker.setLocalWork(items, 1, 1);
        System.out.println("Histogram: ");
        System.out.println(histogramWorker.getGlobalWork()[0]);
        System.out.println(histogramWorker.getLocalWork()[0]);

        int totalLocalScanItems = 256 * groups * items / 2;
        int localItems = totalLocalScanItems / 256;

        WorkerGrid scanWorker = new WorkerGrid1D(totalLocalScanItems);
        scanWorker.setLocalWork(localItems, 1, 1);
        System.out.println("Scan: ");
        System.out.println(scanWorker.getGlobalWork()[0]);
        System.out.println(scanWorker.getLocalWork()[0]);
        System.out.println(scanWorker.getNumberOfWorkgroups()[0]);

        totalLocalScanItems = 256 / 2;
        localItems = totalLocalScanItems;

        WorkerGrid scan2Worker = new WorkerGrid1D(totalLocalScanItems);
        scan2Worker.setLocalWork(localItems, 1, 1);
        System.out.println("Scan2: ");
        System.out.println(scan2Worker.getGlobalWork()[0]);
        System.out.println(scan2Worker.getLocalWork()[0]);

        totalLocalScanItems = 256 * groups * items / 2;
        localItems = totalLocalScanItems / 256;

        WorkerGrid mergeWorker = new WorkerGrid1D(totalLocalScanItems);
        mergeWorker.setLocalWork(localItems, 1, 1);
        System.out.println("Merge: ");
        System.out.println(mergeWorker.getGlobalWork()[0]);
        System.out.println(mergeWorker.getLocalWork()[0]);

        WorkerGrid reorderWorker = new WorkerGrid1D(groups * items);
        reorderWorker.setLocalWork(items, 1, 1);
        System.out.println("Reorder: ");
        System.out.println(reorderWorker.getGlobalWork()[0]);
        System.out.println(reorderWorker.getLocalWork()[0]);

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, keysIn, permutationIn);
        passes = 1;
        for (int pass = 0; pass < passes; pass++) {
            gridScheduler.setWorkerGrid("s0.histogram-" + pass, histogramWorker);
//            gridScheduler.setWorkerGrid("s0.scan-" + pass, scanWorker);
//            gridScheduler.setWorkerGrid("s0.scan2-" + pass, scan2Worker);
//            gridScheduler.setWorkerGrid("s0.merge-" + pass, mergeWorker);
//            gridScheduler.setWorkerGrid("s0.reorder-" + pass, reorderWorker);

            taskGraph = taskGraph
                    .task("histogram-" + pass, Sort::histogram, context, keysIn, size, pass, deviceHistograms);
//                    .task("scan-" + pass, Sort::scan, context, deviceHistograms, deviceSum);
//                    .prebuiltTask("scan-" + pass,
//                            "scan",
//                            "/root/Ported-Spark/sortScan.cl",
//                            new Object[] {deviceHistograms, deviceSum},
//                            new Access[] {Access.READ_WRITE, Access.READ_WRITE},
//                            TornadoRuntime.getTornadoRuntime().getBackend(0).getDevice(0),
//                            new int[] {(int)scanWorker.getGlobalWork()[0]});
//                    .task("scan2-" + pass, Sort::scan, context, deviceSum, deviceTempSum);
//                    .task("merge-" + pass, Sort::merge, context, deviceSum, deviceHistograms);
//                    .task("reorder-" + pass, Sort::reorder, context, keysIn, permutationIn,
//                            size, deviceHistograms, pass, keysOut, permutationOut);

            // Swap
//            IntArray temp = keysIn;
//            keysIn = keysOut;
//            keysOut = temp;

//            temp = permutationIn;
//            permutationIn = permutationOut;
//            permutationOut = temp;
        }
        taskGraph = taskGraph.transferToHost(DataTransferMode.EVERY_EXECUTION, deviceHistograms, keysOut, permutationOut, deviceSum, deviceTempSum);


        ImmutableTaskGraph immutableTaskGraph = taskGraph.snapshot();

        executionPlan = new TornadoExecutionPlan(immutableTaskGraph);

        executionPlan.withWarmUp().withGridScheduler(gridScheduler);
        executionPlan.execute();
        // 10240
        System.out.println("Histograms");
        int sum = 0;
        for (int i = 0; i < deviceHistograms.getSize(); i++) {
            sum += deviceHistograms.get(i);
//            if (deviceHistograms.get(i) >= keysOut.getSize() || deviceHistograms.get(i) < 0) {
//                System.out.println("ERROR");
                System.out.println(deviceHistograms.get(i));
//            }
        }
        System.out.println("Sum of all histograms: " + sum);
//        System.out.println("----------- sum -------------");
//        for (int i = 0; i < deviceSum.getSize(); i++) {
//            System.out.println(deviceSum.get(i));
//        }

        TaskGraph taskGraph1 = new TaskGraph("s1")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, deviceHistograms)
                .task("scan-" + 0, Sort::scan, context, deviceHistograms, deviceSum)
                .transferToHost(DataTransferMode.EVERY_EXECUTION, deviceHistograms, deviceSum);

        ImmutableTaskGraph immutableTaskGraph1 = taskGraph1.snapshot();

        TornadoExecutionPlan executionPlan1 = new TornadoExecutionPlan(immutableTaskGraph1);

        GridScheduler gridScheduler1 = new GridScheduler();
        gridScheduler1.setWorkerGrid("s1.scan-0", scanWorker);
        executionPlan1.withWarmUp().withGridScheduler(gridScheduler1);
        executionPlan1.execute();

        System.out.println("Histograms after scan");
        sum = 0;
        for (int i = 0; i < deviceHistograms.getSize(); i++) {
            sum += deviceHistograms.get(i);
//            if (deviceHistograms.get(i) >= keysOut.getSize() || deviceHistograms.get(i) < 0) {
//                System.out.println("ERROR");
            System.out.println(deviceHistograms.get(i));
//            }
        }
        System.out.println("Sum of all histograms: " + sum);
        System.out.println("----------- sum -------------");
        for (int i = 0; i < deviceSum.getSize(); i++) {
            System.out.println(deviceSum.get(i));
        }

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
