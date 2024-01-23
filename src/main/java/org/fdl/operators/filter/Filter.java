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
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.NoSuchElementException;

public class Filter<T extends Comparable<T>> extends Operator {
    private ArrayList<InternalRow> queue;

    protected ByteArray tornadoFilterResults = null;
    protected int filterResultsIndex = 0;
    final protected ArrayList<InternalRow> listInput;

    final private FilterExpression<T> filterExpression;

    private boolean runCPU = false;

    private int resultCount = 0;

    public Filter(ArrayList<InternalRow> input, FilterExpression<T> filterExpression, boolean runCPU) {
        this.queue = new ArrayList<>(1);
        this.filterExpression = filterExpression;
        this.listInput = input;
        System.out.println("Total inputs to filter: " + listInput.size());
        this.runCPU = runCPU;
        if (!this.runCPU) {
            this.populateResults();
        }
    }

    @Override
    public @NotNull Iterator<InternalRow> iterator() {
        this.filterResultsIndex = 0;
        return new FilterIterator();
    }

    public static void tornadoFilter(DoubleArray values, ByteArray bitmap) {
        for (@Parallel int i = 0; i < values.getSize(); i++) {
            if (values.get(i) > 104700) {
                bitmap.set(i, (byte) 1);
            } else {
                bitmap.set(i, (byte) 0);
            }
        }
    }

    public static void tornadoFilterKernel(KernelContext context, DoubleArray values, IntArray bitmap) {
        int idx = context.globalIdx;

        if (idx < values.getSize()) {
            if (values.get(idx) > 104700) {
                bitmap.set(idx, 1);
            } else {
                bitmap.set(idx, 0);
            }
        }
    }

    public static void tornadoFilterIterator(scala.collection.Iterator<InternalRow> values, IntArray bitmap) {
        for (@Parallel int i = 0; i < 6001215; i++) {
            InternalRow row = values.next().copy();
            double value = row.getDouble(0);
            if (value > 104700) {
                bitmap.set(i, 1);
            } else {
                bitmap.set(i, 0);
            }
        }
    }

    @Override
    public void run() {
//        System.out.println(Thread.currentThread().getName() + " Started");
        java.util.Iterator<InternalRow> filterResults = this.iterator();

        long x = System.nanoTime();
        try {
            while (filterResults.hasNext()) {
                filterResults.next();
                this.resultCount += 1;
            }
        } catch (NoSuchElementException e) {
        }
//        System.out.println(Thread.currentThread().getThreadGroup());

        long y = System.nanoTime();

        System.out.println("Filter result extraction time: " + (y - x) + " " + Thread.currentThread().getName());
    }

    public void populateResults() {
        DoubleArray values = new DoubleArray(listInput.size());
        ByteArray bitmap = new ByteArray(listInput.size());

        System.out.println("Generating TornadoValues");
        long start = System.nanoTime();
        for (int i = 0; i < listInput.size(); i++) {
            values.set(i, listInput.get(i).getDouble(0));
        }
        long end = System.nanoTime();
        System.out.println("TornadoValues Generated");

//        WorkerGrid workerGrid = new WorkerGrid1D(1024 * 16);
//        GridScheduler gridScheduler = new GridScheduler("s0.t0", workerGrid);
//        KernelContext context = new KernelContext();

//        workerGrid.setGlobalWork(1024 * 16, 1, 1);
//        workerGrid.setLocalWork(32, 1, 1);

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, values)
                .task("t0", Filter::tornadoFilter, values, bitmap)
                .transferToHost(DataTransferMode.EVERY_EXECUTION, bitmap);

//        TaskGraph taskGraph = new TaskGraph("s0")
//                .transferToDevice(DataTransferMode.FIRST_EXECUTION, values)
//                .task("t0", Filter::tornadoFilterKernel, context, values, bitmap)
//                .transferToHost(DataTransferMode.EVERY_EXECUTION, bitmap);

//        TaskGraph taskGraph = new TaskGraph("s0")
//                .transferToDevice(DataTransferMode.FIRST_EXECUTION, input)
//                .task("t0", Filter::tornadoFilterIterator, input, bitmap)
//                .transferToHost(DataTransferMode.EVERY_EXECUTION, bitmap);

        ImmutableTaskGraph immutableTaskGraph = taskGraph.snapshot();
        TornadoExecutionPlan executionPlan = new TornadoExecutionPlan(immutableTaskGraph);
        executionPlan.withWarmUp();

        long s = System.nanoTime();
        executionPlan.execute();
        long e = System.nanoTime();

        executionPlan.execute();

        this.tornadoFilterResults = bitmap;
        System.out.println("Generate tornado data input time: " + (end - start));
        System.out.println("Execution plan time: " + (e - s));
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
