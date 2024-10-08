package acceleration.operators.filter.expression;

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

    public int getLeft() {
        return left;
    }
}

