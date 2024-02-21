package org.fdl.operators.hashjoin;

import org.apache.spark.SparkConf;
import org.apache.spark.memory.TaskMemoryManager;
import org.apache.spark.memory.UnifiedMemoryManager;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.BoundReference;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.catalyst.expressions.UnsafeProjection;
import org.apache.spark.sql.catalyst.expressions.UnsafeRow;
import org.apache.spark.sql.execution.joins.LongHashedRelation;
import org.apache.spark.sql.execution.joins.LongToUnsafeRowMap;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.LongType;
import org.apache.spark.unsafe.types.UTF8String;
import scala.collection.JavaConverters;
import scala.collection.Seq;

import javax.xml.crypto.Data;
import java.util.ArrayList;
import java.util.List;

public class HashedRelationAPI {

    private final TaskMemoryManager memoryManager;
    private final List<InternalRow> input;
    private LongHashedRelation longHashedRelation = null;

    public HashedRelationAPI(List<InternalRow> input) {
        this.memoryManager = new TaskMemoryManager(
                new UnifiedMemoryManager(
                        new SparkConf().set("spark.memory.offHeap.enabled", "false"),
                        Long.MAX_VALUE,
                        Long.MAX_VALUE / 2,
                        Runtime.getRuntime().availableProcessors()
                ),
                0
        );
        this.input = input;
    }

    public LongHashedRelation getLongHashedRelation() {
        if (this.longHashedRelation == null)
            this.longHashedRelation = createLongHashedRelation();
        return longHashedRelation;
    }

    public LongHashedRelation createLongHashedRelation() {
        LongToUnsafeRowMap map = new LongToUnsafeRowMap(memoryManager, 1000, false);
        UnsafeProjection keyGenerator = UnsafeProjection.create(new BoundReference(0, DataTypes.LongType, false));

        List<Expression> expressions = new ArrayList<>();
        expressions.add(new BoundReference(0, DataTypes.LongType, false));
        expressions.add(new BoundReference(1, DataTypes.StringType, false));

        UnsafeProjection unsafeProject = UnsafeProjection.create(JavaConverters.asScalaBuffer(expressions).toSeq());

        int numFields = 0;
        for (InternalRow row :
                input) {
            numFields = row.numFields();
            UnsafeRow rowKey = keyGenerator.apply(row);

            // We assume the key is not nullable
            long key = rowKey.getLong(0);
            map.append(key, unsafeProject.apply(row));
        }

        map.optimize();
        return new LongHashedRelation(numFields, map);
    }
}
