package org.fdl.classes;

import org.apache.spark.sql.catalyst.InternalRow;

// codegenStageId=1
final class GeneratedIteratorForCodegenStage1 extends org.apache.spark.sql.execution.BufferedRowIterator {
    private Object[] references;
    private scala.collection.Iterator[] inputs;
    private boolean hashAgg_initAgg_0;
    private boolean hashAgg_bufIsNull_0;
    private long hashAgg_bufValue_0;
    private scala.collection.Iterator inputadapter_input_0;
    private boolean hashAgg_hashAgg_isNull_2_0;
    private boolean hashAgg_hashAgg_isNull_4_0;
    private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] filter_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[4];

    public GeneratedIteratorForCodegenStage1() {
//        this.references = references;
    }

    public void init(int index, scala.collection.Iterator[] inputs) {
        partitionIndex = index;
        this.inputs = inputs;

        inputadapter_input_0 = inputs[0];
        filter_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(2, 0);
        filter_mutableStateArray_0[1] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 0);
        filter_mutableStateArray_0[2] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 0);
        filter_mutableStateArray_0[3] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 0);

    }

    private void hashAgg_doAggregateWithoutKey_0() throws java.io.IOException {
        // initialize aggregation buffer
        hashAgg_bufIsNull_0 = true;
        hashAgg_bufValue_0 = -1L;

        while ( inputadapter_input_0.hasNext()) {
            InternalRow inputadapter_row_0 = (InternalRow) inputadapter_input_0.next();

            do {
                boolean inputadapter_isNull_0 = inputadapter_row_0.isNullAt(3);
                int inputadapter_value_0 = inputadapter_isNull_0 ?
                        -1 : (inputadapter_row_0.getInt(3));

                boolean filter_value_2 = !inputadapter_isNull_0;
                if (!filter_value_2) continue;

                boolean filter_value_3 = false;
                filter_value_3 = inputadapter_value_0 < 3;
                if (!filter_value_3) continue;

//                ((org.apache.spark.sql.execution.metric.SQLMetric) references[0] /* numOutputRows */).add(1);

                // common sub-expressions

                boolean inputadapter_isNull_1 = inputadapter_row_0.isNullAt(4);
                int inputadapter_value_1 = inputadapter_isNull_1 ?
                        -1 : (inputadapter_row_0.getInt(4));

                hashAgg_doConsume_0(inputadapter_value_1, inputadapter_isNull_1);

            } while(false);
            // shouldStop check is eliminated
        }

    }

    private void hashAgg_doConsume_0(int hashAgg_expr_0_0, boolean hashAgg_exprIsNull_0_0) throws java.io.IOException {
        // do aggregate
        // common sub-expressions

        // evaluate aggregate functions and update aggregation buffers
        hashAgg_doAggregate_sum_0(hashAgg_expr_0_0, hashAgg_exprIsNull_0_0);

    }

    private void hashAgg_doAggregate_sum_0(int hashAgg_expr_0_0, boolean hashAgg_exprIsNull_0_0) throws java.io.IOException {
        hashAgg_hashAgg_isNull_2_0 = true;
        long hashAgg_value_2 = -1L;
        do {
            boolean hashAgg_isNull_3 = true;
            long hashAgg_value_3 = -1L;
            hashAgg_hashAgg_isNull_4_0 = true;
            long hashAgg_value_4 = -1L;
            do {
                if (!hashAgg_bufIsNull_0) {
                    hashAgg_hashAgg_isNull_4_0 = false;
                    hashAgg_value_4 = hashAgg_bufValue_0;
                    continue;
                }

                if (!false) {
                    hashAgg_hashAgg_isNull_4_0 = false;
                    hashAgg_value_4 = 0L;
                    continue;
                }

            } while (false);
            boolean hashAgg_isNull_7 = hashAgg_exprIsNull_0_0;
            long hashAgg_value_7 = -1L;
            if (!hashAgg_exprIsNull_0_0) {
                hashAgg_value_7 = (long) hashAgg_expr_0_0;
            }
            if (!hashAgg_isNull_7) {
                hashAgg_isNull_3 = false; // resultCode could change nullability.

                hashAgg_value_3 = hashAgg_value_4 + hashAgg_value_7;

            }
            if (!hashAgg_isNull_3) {
                hashAgg_hashAgg_isNull_2_0 = false;
                hashAgg_value_2 = hashAgg_value_3;
                continue;
            }

            if (!hashAgg_bufIsNull_0) {
                hashAgg_hashAgg_isNull_2_0 = false;
                hashAgg_value_2 = hashAgg_bufValue_0;
                continue;
            }

        } while (false);

        hashAgg_bufIsNull_0 = hashAgg_hashAgg_isNull_2_0;
        hashAgg_bufValue_0 = hashAgg_value_2;
    }

    protected void processNext() throws java.io.IOException {
        while (!hashAgg_initAgg_0) {
            hashAgg_initAgg_0 = true;

            long hashAgg_beforeAgg_0 = System.nanoTime();
            hashAgg_doAggregateWithoutKey_0();
//            ((org.apache.spark.sql.execution.metric.SQLMetric) references[2] /* aggTime */).add((System.nanoTime() - hashAgg_beforeAgg_0) / 1000000);

            // output the result

//            ((org.apache.spark.sql.execution.metric.SQLMetric) references[1] /* numOutputRows */).add(1);
            filter_mutableStateArray_0[3].reset();

            filter_mutableStateArray_0[3].zeroOutNullBytes();

            if (hashAgg_bufIsNull_0) {
                filter_mutableStateArray_0[3].setNullAt(0);
            } else {
                filter_mutableStateArray_0[3].write(0, hashAgg_bufValue_0);
            }
            append((filter_mutableStateArray_0[3].getRow()));
        }
    }

}