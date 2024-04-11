package org.fdl.operators.sort;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeRow;
import org.apache.spark.sql.types.StructType;
import org.fdl.operators.Operator;
import org.jetbrains.annotations.NotNull;

import java.util.*;
import java.util.function.Consumer;

public class Sort  extends Operator {
    private final ArrayList<UnsafeRow> inputs;
    private final StructType schema;
    private UnsafeExternalRowSorter sorter;
    private scala.collection.Iterator<InternalRow> sortedIterator; // TODO: is this UnsafeRow?
    private boolean needToSort;

    private long executionTime;

    private final List<UnsafeRow> outputRow;


//    private Iterator<InternalRow> inputAdapter; TODO: do I need this?

    public Sort(ArrayList<UnsafeRow> inputs, StructType schema, SortExec sorter) {
        this.inputs = inputs;
        this.schema = schema;
        this.needToSort = true;
        this.sorter = sorter.createSorter();

        this.outputRow = new ArrayList<UnsafeRow>();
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
        try {
            this.processNext();
        } catch (java.io.IOException e) {
            e.printStackTrace();
        }

        this.executionTime = (System.nanoTime() - startTime);
    }

    public long getExecutionTime() {
        return executionTime;
    }
}
