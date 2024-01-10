package org.fdl.operators.filter;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.Operator;
import org.jetbrains.annotations.NotNull;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.NoSuchElementException;

public class Filter<T extends Comparable<T>> extends Operator {
    private ArrayList<InternalRow> queue;
    final private Iterator<InternalRow> input;

    final private int columnIndex;

    final private T value;

    final private FilterExpression filterExpression;


    public Filter(Iterator<InternalRow> input, FilterExpression<T> filterExpression, int columnIndex, T value) {
        this.queue = new ArrayList<>(1);
        this.input = input;
        this.columnIndex = columnIndex;
        this.filterExpression = filterExpression;
        this.value = value;
    }

    public InternalRow doExecute() {

    }

    @Override
    public @NotNull Iterator<InternalRow> iterator() {
        return new FilterIterator();
    }

    public ArrayList<InternalRow> getQueue() {
        return queue;
    }

    public Iterator<InternalRow> getInput() {
        return input;
    }

    private class FilterIterator implements Iterator<InternalRow> {

        @Override
        public boolean hasNext() {
            return input.hasNext();
        }

        @Override
        public InternalRow next() throws NoSuchElementException {
            while(input.hasNext()) {
                InternalRow next = input.next();
                if (filterExpression.evaluate(next)) {
                    return next;
                }
            }

            throw new NoSuchElementException("from filter operator");
        }
    }

}
