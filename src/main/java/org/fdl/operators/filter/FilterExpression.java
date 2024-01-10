package org.fdl.operators.filter;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.DataType;

public abstract class FilterExpression<T extends Comparable<T>> {
    final int left;
    final T right;

    final DataType dataType;

    public FilterExpression(int left, T right, DataType dataType) {
        this.left = left;
        this.right = right;
        this.dataType = dataType;
    }
    abstract public boolean evaluate(InternalRow row);
    public int compare(T leftValue) {
        if (leftValue == null && right == null) {
            return 0;
        }

        if (leftValue == null) {
            return -1;
        }

        if (right == null) {
            return 1;
        }

        return leftValue.compareTo(right);
    }

}

class EqualFilter<T extends Comparable<T>> extends FilterExpression<T> {

    public EqualFilter(int left, T right, DataType dataType) {
        super(left, right, dataType);
    }

    @Override
    public boolean evaluate(InternalRow row) {
        int compareValue = this.compare((T)row.get(this.left, this.dataType));

        return compareValue == 0;
    }
}

class GreaterFilter<T extends Comparable<T>> extends FilterExpression<T> {

    public GreaterFilter(int left, T right, DataType dataType) {
        super(left, right, dataType);
    }

    @Override
    public boolean evaluate(InternalRow row) {
        int compareValue = this.compare((T)row.get(this.left, this.dataType));

        return compareValue > 0;
    }
}

class LessFilter<T extends Comparable<T>> extends FilterExpression<T> {

    public LessFilter(int left, T right, DataType dataType) {
        super(left, right, dataType);
    }

    @Override
    public boolean evaluate(InternalRow row) {
        int compareValue = this.compare((T)row.get(this.left, this.dataType));

        return compareValue < 0;
    }
}

class GreaterEqualFilter<T extends Comparable<T>> extends FilterExpression<T> {

    public GreaterEqualFilter(int left, T right, DataType dataType) {
        super(left, right, dataType);
    }

    @Override
    public boolean evaluate(InternalRow row) {
        int compareValue = this.compare((T)row.get(this.left, this.dataType));

        return compareValue >= 0;
    }
}

class LessEqualFilter<T extends Comparable<T>> extends FilterExpression<T> {

    public LessEqualFilter(int left, T right, DataType dataType) {
        super(left, right, dataType);
    }

    @Override
    public boolean evaluate(InternalRow row) {
        int compareValue = this.compare((T)row.get(this.left, this.dataType));

        return compareValue <= 0;
    }
}