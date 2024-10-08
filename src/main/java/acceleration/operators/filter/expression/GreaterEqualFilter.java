package acceleration.operators.filter.expression;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.DataType;

public class GreaterEqualFilter<T extends Comparable<T>> extends FilterExpression<T> {

    public GreaterEqualFilter(int left, T right, DataType dataType) {
        super(left, right, dataType);
    }

    @Override
    public boolean evaluate(InternalRow row) {
        int compareValue = this.compare((T) row.get(this.left, this.dataType));

        return compareValue >= 0;
    }
}
