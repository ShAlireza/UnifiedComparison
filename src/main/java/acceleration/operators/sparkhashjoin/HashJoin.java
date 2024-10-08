package acceleration.operators.sparkhashjoin;

import acceleration.operators.Operator;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeRow;
import org.apache.spark.sql.execution.joins.LongHashedRelation;
import org.jetbrains.annotations.NotNull;

import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

public class HashJoin extends Operator {
    private final LongHashedRelation hashedRelation;
    private final List<InternalRow> input;
    private final int column;
    private int hashJoinResultIndex;

    public HashJoin(LongHashedRelation hashedRelation, List<InternalRow> input, int column) {
        this.hashedRelation = hashedRelation;
        this.input = input;
        this.column = column;
    }

    @Override
    public @NotNull Iterator<InternalRow> iterator() {
        this.hashJoinResultIndex = 0;
        return new HashJoinIterator();
    }

    @Override
    public void run() {

    }

    private class HashJoinIterator implements Iterator<InternalRow> {
        @Override
        public boolean hasNext() {
            return hashJoinResultIndex < input.size();
        }

        @Override
        public InternalRow next() {
            while (hashJoinResultIndex < input.size()) {
                UnsafeRow row = (UnsafeRow) hashedRelation.getValue(input.get(hashJoinResultIndex).getLong(column));
                if (row != null) {
                    return input.get(hashJoinResultIndex++);
                }
                hashJoinResultIndex++;
            }
            throw new NoSuchElementException("from filter operator");
        }
    }
}
