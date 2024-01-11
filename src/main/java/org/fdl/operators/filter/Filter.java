package org.fdl.operators.filter;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.Operator;
import org.fdl.operators.filter.expression.FilterExpression;
import org.jetbrains.annotations.NotNull;

import scala.collection.immutable.List;
import uk.ac.manchester.tornado.api.ImmutableTaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.annotations.Parallel;
import uk.ac.manchester.tornado.api.annotations.Reduce;

import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.NoSuchElementException;

public class Filter<T extends Comparable<T>> extends Operator {
    private ArrayList<InternalRow> queue;

    protected IntArray tornadoFilterResults = null;
    protected int filterResultsIndex = 0;
    final private scala.collection.Iterator<InternalRow> input;

    final protected ArrayList<InternalRow> listInput;

    final private FilterExpression<T> filterExpression;

    private boolean runCPU = false;

    public Filter(scala.collection.Iterator<InternalRow> input, FilterExpression<T> filterExpression, boolean runCPU) {
        this.queue = new ArrayList<>(1);
        this.input = input;
        this.filterExpression = filterExpression;
        this.listInput = new ArrayList<>();
        this.runCPU = runCPU;
        if (!this.runCPU) {

            long start = System.nanoTime();
            while (input.hasNext()) {
                InternalRow row = input.next();
                listInput.add(row.copy());
            }
            long end = System.nanoTime();
            System.out.println("Data materialization time in filter: " + (end - start));
            this.populateResults();
        }
    }

    @Override
    public @NotNull Iterator<InternalRow> iterator() {
        return new FilterIterator();
    }

    public static void tornadoFilter(DoubleArray values, IntArray flags) {
        for (@Parallel int i = 0; i < values.getSize(); i++) {
            if (values.get(i) > 104700) {
                flags.set(i, 1);
            } else {
                flags.set(i, 0);
            }
        }
    }

    public static void tornadoFilterIterator(scala.collection.Iterator<InternalRow> values, IntArray flags) {
        for (@Parallel int i = 0; i < 6001215; i++) {
            InternalRow row = values.next().copy();
            double value = row.getDouble(0);
            if (value > 104700) {
                flags.set(i , 1);
            } else {
                flags.set(i, 0);
            }
        }
    }

    public void populateResults() {
        DoubleArray tornadoValues = new DoubleArray(listInput.size());
        IntArray tornadoFlags = new IntArray(listInput.size());

        System.out.println("Generating TornadoValues");
        for (int i = 0; i < listInput.size(); i++) {
            tornadoValues.set(i, listInput.get(i).getDouble(0));
        }
        System.out.println("TornadoValues Generated");

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.FIRST_EXECUTION, tornadoValues)
                .task("t0", Filter::tornadoFilter, tornadoValues, tornadoFlags)
                .transferToHost(DataTransferMode.EVERY_EXECUTION, tornadoFlags);

//        TaskGraph taskGraph = new TaskGraph("s0")
//                .transferToDevice(DataTransferMode.FIRST_EXECUTION, input)
//                .task("t0", Filter::tornadoFilterIterator, input, tornadoFlags)
//                .transferToHost(DataTransferMode.EVERY_EXECUTION, tornadoFlags);

        ImmutableTaskGraph immutableTaskGraph = taskGraph.snapshot();
        TornadoExecutionPlan executionPlan = new TornadoExecutionPlan(immutableTaskGraph);
        executionPlan.withWarmUp();

        executionPlan.execute();

        this.tornadoFilterResults = tornadoFlags;
    }

    public ArrayList<InternalRow> getQueue() {
        return queue;
    }

    public IntArray getTornadoFilterResults() {
        return tornadoFilterResults;
    }

    private class FilterIterator implements Iterator<InternalRow> {

        @Override
        public boolean hasNext() {
            if (runCPU) {
                return input.hasNext();
            }
            return filterResultsIndex < tornadoFilterResults.getSize();
        }

        @Override
        public InternalRow next() throws NoSuchElementException {
            if (runCPU) {
                while (input.hasNext()) {
                    InternalRow next = input.next();
                    if (filterExpression.evaluate(next)) {
                        return next;
                    }
                }
                throw new NoSuchElementException("from filter operator");
            }

            else {
                if (filterResultsIndex >= tornadoFilterResults.getSize()) {
                    throw new NoSuchElementException("from filter operator");
                }
                while (tornadoFilterResults.get(filterResultsIndex) != 1) {
                    filterResultsIndex++;
                    if (filterResultsIndex >= tornadoFilterResults.getSize()) {
                        throw new NoSuchElementException("from filter operator");
                    }
                }
                InternalRow result = listInput.get(filterResultsIndex);

                filterResultsIndex++;

                return result;
            }
        }
    }

}
