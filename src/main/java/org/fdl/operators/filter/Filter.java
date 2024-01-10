package org.fdl.operators.filter;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.Operator;
import org.fdl.operators.filter.expression.FilterExpression;
import org.jetbrains.annotations.NotNull;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.NoSuchElementException;

public class Filter<T extends Comparable<T>> extends Operator {
    private ArrayList<InternalRow> queue;
    final private scala.collection.Iterator<InternalRow> input;
    final private FilterExpression filterExpression;


    public Filter(scala.collection.Iterator<InternalRow> input, FilterExpression<T> filterExpression) {
        this.queue = new ArrayList<>(1);
        this.input = input;
        this.filterExpression = filterExpression;
    }

    @Override
    public @NotNull Iterator<InternalRow> iterator() {
        return new FilterIterator();
    }

    public ArrayList<InternalRow> getQueue() {
        return queue;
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
