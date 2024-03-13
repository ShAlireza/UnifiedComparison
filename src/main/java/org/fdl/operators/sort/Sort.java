package org.fdl.operators.sort;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeRow;
import org.apache.spark.sql.types.StructType;
import org.fdl.operators.Operator;
import org.jetbrains.annotations.NotNull;

import java.util.*;
import java.util.function.Consumer;

public class Sort  extends Operator {
    private final scala.collection.Iterator<InternalRow> inputs;
    private final StructType schema;
    private UnsafeExternalRowSorter sorter;
    private scala.collection.Iterator<InternalRow> sortedIterator; // TODO: is this UnsafeRow?
    private boolean needToSort;

    private long executionTime;

    private final List<UnsafeRow> outputRow;


//    private Iterator<InternalRow> inputAdapter; TODO: do I need this?

    public Sort(scala.collection.Iterator<InternalRow> inputs, StructType schema, SortExec sorter) {
        this.inputs = inputs;
        this.schema = schema;
        this.needToSort = true;
        this.sorter = sorter.createSorter();

        this.outputRow = new ArrayList<UnsafeRow>();
    }

    private void addToSorter() {
        while (this.inputs.hasNext()) {
            InternalRow inputAdapterRow = inputs.next();
            try {
                sorter.insertRow((UnsafeRow) inputAdapterRow);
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
            this.outputRow.add(sortOutputRow);

            // TODO: what is this?
//            if (this.shouldStop()) {
//                return;
//            }
        }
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
}
