package org.fdl.operators.filter;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.Operator;
import org.fdl.operators.filter.expression.FilterExpression;
import org.jetbrains.annotations.NotNull;

import uk.ac.manchester.tornado.api.*;
import uk.ac.manchester.tornado.api.annotations.Parallel;

import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.FloatArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Random;

public class Filter<T extends Comparable<T>> extends Operator {
    private ArrayList<InternalRow> queue;

    protected ByteArray tornadoFilterResults = null;
    protected int filterResultsIndex = 0;
    protected ArrayList<InternalRow> listInput;

    private float[] listInpuColumn;

    final private FilterExpression<T> filterExpression;

    private boolean runCPU = false;

    private int resultCount = 0;

    private long executionTime = 0;

    private long tornadoDataGenerationTime = 0;

    public Filter(ArrayList<InternalRow> input, FilterExpression<T> filterExpression, boolean runCPU) {
        this.queue = new ArrayList<>(1);
        this.filterExpression = filterExpression;
        this.listInput = input;
        this.runCPU = runCPU;
        if (!this.runCPU) {
            this.populateResults();
        }
    }

    public Filter(float[] input, FilterExpression<T> filterExpression, boolean runCPU) {
        this.queue = new ArrayList<>(1);
        this.filterExpression = filterExpression;
        this.listInpuColumn = generateRandomData(input.length * 4);
//        System.out.println(this.listInpuColumn.length);
        this.runCPU = runCPU;
        if (!this.runCPU) {
            this.populateResults();
        }
    }

    public float[] generateRandomData(int size) {
        float[] data = new float[size];
        Random r = new Random();
        for (int i = 0; i < size; i++) {
            data[i] = r.nextFloat();
        }

        return data;
    }
    @Override
    public @NotNull Iterator<InternalRow> iterator() {
        this.filterResultsIndex = 0;
        return new FilterIterator();
    }

    public boolean evaluate(Float value) {
        return value > 104700;
    }

    public void rawFilter() {

//        for (float value : this.listInpuColumn) {
        for (InternalRow row : this.listInput) {
            float value = row.getFloat(0);
//            if (evaluate(value)) {
            if (value > 104700) {
                this.resultCount++;
            }
        }
    }

    public static void tornadoFilter(FloatArray values, ByteArray bitmap) {
//        bitmap.set(0, (byte)1);
        for (@Parallel int i = 0; i < values.getSize(); i++) {
            if (values.get(i) > 104700) {
                bitmap.set(i, (byte) 1);
            } else {
                bitmap.set(i, (byte) 0);
            }
        }
    }

    public static void tornadoFilterKernel(KernelContext context, FloatArray values, ByteArray bitmap) {
        int idx = context.globalIdx;

        if (idx < values.getSize()) {
            if (values.get(idx) > 104700) {
                bitmap.set(idx, (byte)1);
            } else {
                bitmap.set(idx, (byte)0);
            }
        }
    }

    @Override
    public void run() {
        java.util.Iterator<InternalRow> filterResults = this.iterator();

        long x = System.nanoTime();
//        try {
//            while (filterResults.hasNext()) {
//                filterResults.next();
//                this.resultCount += 1;
//            }
//        } catch (NoSuchElementException e) {
//        }
        this.rawFilter();
        long y = System.nanoTime();

        this.executionTime = (y - x);
    }

    public void populateResults() {
        FloatArray values = new FloatArray(listInput.size());
        ByteArray bitmap = new ByteArray(listInput.size());

        long start = System.nanoTime();
        for (int i = 0; i < listInput.size(); i++) {
            values.set(i, listInput.get(i).getFloat(0));
        }
        System.out.println(values.get(values.getSize() - 1));
        long end = System.nanoTime();

//        WorkerGrid workerGrid = new WorkerGrid1D(listInput.size());
//        GridScheduler gridScheduler = new GridScheduler("s0.t0", workerGrid);
//        KernelContext context = new KernelContext();

//        workerGrid.setGlobalWork(listInput.size(), 1, 1);
//        workerGrid.setLocalWork(listInput.size(), 1, 1);
//        workerGrid.setLocalWorkToNull();

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, values)
                .task("t0", Filter::tornadoFilter, values, bitmap)
                .transferToHost(DataTransferMode.EVERY_EXECUTION, bitmap);

//        TaskGraph taskGraph = new TaskGraph("s0")
//                .transferToDevice(DataTransferMode.FIRST_EXECUTION, values)
//                .task("t0", Filter::tornadoFilterKernel, context, values, bitmap)
//                .transferToHost(DataTransferMode.EVERY_EXECUTION, bitmap);

        ImmutableTaskGraph immutableTaskGraph = taskGraph.snapshot();
        TornadoExecutionPlan executionPlan = new TornadoExecutionPlan(immutableTaskGraph);

        executionPlan.withWarmUp();
//        executionPlan.withGridScheduler(gridScheduler);
        executionPlan.execute();

        long s = System.nanoTime();
        executionPlan.execute();
        long e = System.nanoTime();

        this.tornadoFilterResults = bitmap;
        this.tornadoDataGenerationTime = (end - start);
        this.executionTime = (e - s);
    }

    public ArrayList<InternalRow> getQueue() {
        return queue;
    }

    public ByteArray getTornadoFilterResults() {
        return tornadoFilterResults;
    }

    public int getResultCount() {
        return resultCount;
    }

    public double getExecutionTime() {
        return executionTime;
    }

    public void printExecutionTime() {
        System.out.println("Filter Generate results time: " + this.executionTime);
    }

    public void printTornadoDataGenerationTime() {
        System.out.println("Generate tornado data input time: " + this.tornadoDataGenerationTime);
    }

    public double getTornadoDataGenerationTime() {
        return tornadoDataGenerationTime;
    }

    private class FilterIterator implements Iterator<InternalRow> {

        @Override
        public boolean hasNext() {
            return filterResultsIndex < listInput.size();
        }

        @Override
        public InternalRow next() throws NoSuchElementException {
            if (runCPU) {
                while (filterResultsIndex < listInput.size()) {
                    if (filterExpression.evaluate(listInput.get(filterResultsIndex))) {
                        return listInput.get(filterResultsIndex++);
                    }
                    filterResultsIndex++;
                }
            } else {
                while (filterResultsIndex < listInput.size()) {
                    if (tornadoFilterResults.get(filterResultsIndex) == (byte) 1) {
                        return listInput.get(filterResultsIndex++);
                    }
                    filterResultsIndex++;
                }
            }
            throw new NoSuchElementException("from filter operator");
        }
    }

}
