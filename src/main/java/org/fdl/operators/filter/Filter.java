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

    final protected DoubleArray arrayInput;
    final private FilterExpression<T> filterExpression;


    public Filter(scala.collection.Iterator<InternalRow> input, FilterExpression<T> filterExpression) {
        this.queue = new ArrayList<>(1);
        this.input = input;
        this.filterExpression = filterExpression;
        this.listInput = new ArrayList<>();
        this.arrayInput = new DoubleArray(1000);
        int i = 0;
        while (input.hasNext()) {
            InternalRow row = input.next();
            System.out.println(row);
            this.arrayInput.set(i, row.getDouble(0));
//            listInput.add(row);
            System.out.println("After adding items");
            i++;
//            System.out.println(listInput.getLast());
        }
        System.out.println(this.arrayInput.get(0));
        System.out.println(this.arrayInput.get(1));
//        System.out.println(listInput.getFirst());
        this.populateResults();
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

    public void populateResults() {
//        DoubleArray tornadoValues = new DoubleArray(listInput.size());
        IntArray tornadoFlags = new IntArray(1000);

//        System.out.println("Generating TornadoValues");
//        for (int i = 0; i < listInput.size(); i++) {
//            if (i % 100 == 0) {
//                System.out.println(i);
//            }
//            System.out.println(listInput.apply(i));
//            System.out.println(listInput.get(i));
//            tornadoValues.set(i, listInput.get(i).getDouble(0));
//        }
        System.out.println("TornadoValues Generated");

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.FIRST_EXECUTION, arrayInput)
                .task("t0", Filter::tornadoFilter, arrayInput, tornadoFlags)
                .transferToHost(DataTransferMode.EVERY_EXECUTION, tornadoFlags);

        ImmutableTaskGraph immutableTaskGraph = taskGraph.snapshot();
        TornadoExecutionPlan executionPlan = new TornadoExecutionPlan(immutableTaskGraph);
        executionPlan.withWarmUp();

        executionPlan.execute();

        System.out.println(Arrays.toString(tornadoFlags.toHeapArray()));
        System.out.println(Arrays.toString(arrayInput.toHeapArray()));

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
            return filterResultsIndex < tornadoFilterResults.getSize();
//            return input.hasNext();
        }

        @Override
        public InternalRow next() throws NoSuchElementException {
//            while(input.hasNext()) {
//                InternalRow next = input.next();
//                if (filterExpression.evaluate(next)) {
//                    return next;
//                }
//            }
            System.out.println("Next is called");
            System.out.println("filterResultsIndex: " + filterResultsIndex);
            if (filterResultsIndex >= tornadoFilterResults.getSize()) {
                System.out.println("Iterator finished: " + filterResultsIndex);
                throw new NoSuchElementException("from filter operator");
            }
            while (tornadoFilterResults.get(filterResultsIndex) != 1) {
                filterResultsIndex++;
            }
            InternalRow result = listInput.get(filterResultsIndex);
            System.out.println("=============== Result Found ===============");
            System.out.println(result);
            System.out.println("=============== ============ ===============");

            filterResultsIndex++;

            return result;
        }
    }

}
