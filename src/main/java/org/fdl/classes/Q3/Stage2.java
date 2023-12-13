package org.fdl.classes;

import org.apache.spark.sql.catalyst.InternalRow;

// codegenStageId=2
final class GeneratedIteratorForCodegenStage2 extends org.apache.spark.sql.execution.BufferedRowIterator {
    private Object[] references;
    private scala.collection.Iterator[] inputs;
    private boolean hashAgg_initAgg_0;
    private boolean hashAgg_bufIsNull_0;
    private long hashAgg_bufValue_0;
    private scala.collection.Iterator inputadapter_input_0;
    private boolean hashAgg_hashAgg_isNull_3_0;
    private boolean hashAgg_hashAgg_isNull_5_0;
    private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] hashAgg_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[1];

    public GeneratedIteratorForCodegenStage2() {
//        this.references = references;
    }

    public void init(int index, scala.collection.Iterator[] inputs) {
        partitionIndex = index;
        this.inputs = inputs;

        inputadapter_input_0 = inputs[0];
        hashAgg_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 0);

    }

    private void hashAgg_doAggregateWithoutKey_0() throws java.io.IOException {
        // initialize aggregation buffer
        hashAgg_bufIsNull_0 = true;
        hashAgg_bufValue_0 = -1L;

        while ( inputadapter_input_0.hasNext()) {
            InternalRow inputadapter_row_0 = (InternalRow) inputadapter_input_0.next();

            boolean inputadapter_isNull_0 = inputadapter_row_0.isNullAt(0);
            long inputadapter_value_0 = inputadapter_isNull_0 ?
                    -1L : (inputadapter_row_0.getLong(0));

            hashAgg_doConsume_0(inputadapter_row_0, inputadapter_value_0, inputadapter_isNull_0);
            // shouldStop check is eliminated
        }

    }

    private void hashAgg_doConsume_0(InternalRow inputadapter_row_0, long hashAgg_expr_0_0, boolean hashAgg_exprIsNull_0_0) throws java.io.IOException {
        // do aggregate
        // common sub-expressions

        // evaluate aggregate functions and update aggregation buffers
        hashAgg_doAggregate_sum_0(hashAgg_exprIsNull_0_0, hashAgg_expr_0_0);

    }

    private void hashAgg_doAggregate_sum_0(boolean hashAgg_exprIsNull_0_0, long hashAgg_expr_0_0) throws java.io.IOException {
        hashAgg_hashAgg_isNull_3_0 = true;
        long hashAgg_value_3 = -1L;
        do {
            boolean hashAgg_isNull_4 = true;
            long hashAgg_value_4 = -1L;
            hashAgg_hashAgg_isNull_5_0 = true;
            long hashAgg_value_5 = -1L;
            do {
                if (!hashAgg_bufIsNull_0) {
                    hashAgg_hashAgg_isNull_5_0 = false;
                    hashAgg_value_5 = hashAgg_bufValue_0;
                    continue;
                }

                if (!false) {
                    hashAgg_hashAgg_isNull_5_0 = false;
                    hashAgg_value_5 = 0L;
                    continue;
                }

            } while (false);

            if (!hashAgg_exprIsNull_0_0) {
                hashAgg_isNull_4 = false; // resultCode could change nullability.

                hashAgg_value_4 = hashAgg_value_5 + hashAgg_expr_0_0;

            }
            if (!hashAgg_isNull_4) {
                hashAgg_hashAgg_isNull_3_0 = false;
                hashAgg_value_3 = hashAgg_value_4;
                continue;
            }

            if (!hashAgg_bufIsNull_0) {
                hashAgg_hashAgg_isNull_3_0 = false;
                hashAgg_value_3 = hashAgg_bufValue_0;
                continue;
            }

        } while (false);

        hashAgg_bufIsNull_0 = hashAgg_hashAgg_isNull_3_0;
        hashAgg_bufValue_0 = hashAgg_value_3;
    }

    protected void processNext() throws java.io.IOException {
        while (!hashAgg_initAgg_0) {
            hashAgg_initAgg_0 = true;

            long hashAgg_beforeAgg_0 = System.nanoTime();
            hashAgg_doAggregateWithoutKey_0();
//            ((org.apache.spark.sql.execution.metric.SQLMetric) references[1] /* aggTime */).add((System.nanoTime() - hashAgg_beforeAgg_0) / 1000000);

            // output the result

//            ((org.apache.spark.sql.execution.metric.SQLMetric) references[0] /* numOutputRows */).add(1);
            hashAgg_mutableStateArray_0[0].reset();

            hashAgg_mutableStateArray_0[0].zeroOutNullBytes();

            if (hashAgg_bufIsNull_0) {
                hashAgg_mutableStateArray_0[0].setNullAt(0);
            } else {
                hashAgg_mutableStateArray_0[0].write(0, hashAgg_bufValue_0);
            }
            append((hashAgg_mutableStateArray_0[0].getRow()));
        }
    }

}

