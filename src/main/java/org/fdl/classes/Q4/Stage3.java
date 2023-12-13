package org.fdl.classes;

// codegenStageId=3
final class GeneratedIteratorForCodegenStage3 extends org.apache.spark.sql.execution.BufferedRowIterator {
    private Object[] references;
    private scala.collection.Iterator[] inputs;
    private scala.collection.Iterator inputadapter_input_0;
    private boolean serializefromobject_resultIsNull_0;
    private boolean serializefromobject_resultIsNull_1;
    private boolean serializefromobject_resultIsNull_2;
    private boolean serializefromobject_resultIsNull_3;
    private boolean serializefromobject_resultIsNull_4;
    private java.lang.String[] mapelements_mutableStateArray_0 = new java.lang.String[6];
    private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] deserializetoobject_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[9];
    private java.lang.String[][] mapelements_mutableStateArray_1 = new java.lang.String[1][];

    public GeneratedIteratorForCodegenStage3(Object[] references) {
        this.references = references;
    }

    public void init(int index, scala.collection.Iterator[] inputs) {
        partitionIndex = index;
        this.inputs = inputs;
        inputadapter_input_0 = inputs[0];
        deserializetoobject_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
        deserializetoobject_mutableStateArray_0[1] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);

        deserializetoobject_mutableStateArray_0[2] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
        deserializetoobject_mutableStateArray_0[3] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
        deserializetoobject_mutableStateArray_0[4] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
        deserializetoobject_mutableStateArray_0[5] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
        deserializetoobject_mutableStateArray_0[6] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(9, 160);
        deserializetoobject_mutableStateArray_0[7] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(9, 160);
        deserializetoobject_mutableStateArray_0[8] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 0);

    }

    private void mapelements_doConsume_0(java.lang.String mapelements_expr_0_0, boolean mapelements_exprIsNull_0_0) throws java.io.IOException {
        boolean mapelements_isNull_1 = true;
        java.lang.String[] mapelements_value_1 = null;
        mapelements_mutableStateArray_0[0] = mapelements_expr_0_0;

        mapelements_isNull_1 = false;
        if (!mapelements_isNull_1) {
            Object mapelements_funcResult_0 = null;
            mapelements_funcResult_0 = ((scala.Function1) references[0] /* literal */).apply(mapelements_mutableStateArray_0[0]);

            if (mapelements_funcResult_0 != null) {
                mapelements_value_1 = (java.lang.String[]) mapelements_funcResult_0;
            } else {
                mapelements_isNull_1 = true;
            }

        }

        mapelements_doConsume_1(mapelements_value_1, mapelements_isNull_1);

    }

    private void deserializetoobject_doConsume_0(InternalRow inputadapter_row_0, UTF8String deserializetoobject_expr_0_0, boolean deserializetoobject_exprIsNull_0_0) throws java.io.IOException {
        boolean deserializetoobject_isNull_0 = true;
        java.lang.String deserializetoobject_value_0 = null;
        if (!deserializetoobject_exprIsNull_0_0) {
            deserializetoobject_isNull_0 = false;
            if (!deserializetoobject_isNull_0) {
                Object deserializetoobject_funcResult_0 = null;
                deserializetoobject_funcResult_0 = deserializetoobject_expr_0_0.toString();
                deserializetoobject_value_0 = (java.lang.String) deserializetoobject_funcResult_0;

            }
        }

        mapelements_doConsume_0(deserializetoobject_value_0, deserializetoobject_isNull_0);

    }

    private void mapelements_doConsume_1(java.lang.String[] mapelements_expr_0_1, boolean mapelements_exprIsNull_0_1) throws java.io.IOException {
        boolean mapelements_isNull_6 = true;
        main.scala.Order mapelements_value_6 = null;
        mapelements_mutableStateArray_1[0] = mapelements_expr_0_1;

        mapelements_isNull_6 = false;
        if (!mapelements_isNull_6) {
            Object mapelements_funcResult_1 = null;
            mapelements_funcResult_1 = ((scala.Function1) references[1] /* literal */).apply(mapelements_mutableStateArray_1[0]);

            if (mapelements_funcResult_1 != null) {
                mapelements_value_6 = (main.scala.Order) mapelements_funcResult_1;
            } else {
                mapelements_isNull_6 = true;
            }

        }

        serializefromobject_doConsume_0(mapelements_value_6, mapelements_isNull_6);

    }

    private void serializefromobject_doConsume_0(main.scala.Order serializefromobject_expr_0_0, boolean serializefromobject_exprIsNull_0_0) throws java.io.IOException {
        do {
            serializefromobject_resultIsNull_0 = false;

            if (!serializefromobject_resultIsNull_0) {
                if (serializefromobject_exprIsNull_0_0) {
                    throw new NullPointerException(((java.lang.String) references[4] /* errMsg */));
                }
                boolean serializefromobject_isNull_10 = true;
                java.lang.String serializefromobject_value_10 = null;
                serializefromobject_isNull_10 = false;
                if (!serializefromobject_isNull_10) {
                    Object serializefromobject_funcResult_0 = null;
                    serializefromobject_funcResult_0 = serializefromobject_expr_0_0.o_orderstatus();

                    if (serializefromobject_funcResult_0 != null) {
                        serializefromobject_value_10 = (java.lang.String) serializefromobject_funcResult_0;
                    } else {
                        serializefromobject_isNull_10 = true;
                    }

                }
                serializefromobject_resultIsNull_0 = serializefromobject_isNull_10;
                mapelements_mutableStateArray_0[1] = serializefromobject_value_10;
            }

            boolean serializefromobject_isNull_9 = serializefromobject_resultIsNull_0;
            UTF8String serializefromobject_value_9 = null;
            if (!serializefromobject_resultIsNull_0) {
                serializefromobject_value_9 = org.apache.spark.unsafe.types.UTF8String.fromString(mapelements_mutableStateArray_0[1]);
            }

            boolean filter_value_2 = !serializefromobject_isNull_9;
            if (!filter_value_2) continue;

            boolean filter_value_3 = false;
            filter_value_3 = serializefromobject_value_9.equals(((UTF8String) references[12] /* literal */));
            if (!filter_value_3) continue;

            ((org.apache.spark.sql.execution.metric.SQLMetric) references[11] /* numOutputRows */).add(1);

            // common sub-expressions

            if (serializefromobject_exprIsNull_0_0) {
                throw new NullPointerException(((java.lang.String) references[2] /* errMsg */));
            }
            boolean serializefromobject_isNull_1 = true;
            long serializefromobject_value_1 = -1L;
            serializefromobject_isNull_1 = false;
            if (!serializefromobject_isNull_1) {
                serializefromobject_value_1 = serializefromobject_expr_0_0.o_orderkey();
            }
            deserializetoobject_mutableStateArray_0[8].reset();

            deserializetoobject_mutableStateArray_0[8].zeroOutNullBytes();

            deserializetoobject_mutableStateArray_0[8].write(0, serializefromobject_value_1);
            append((deserializetoobject_mutableStateArray_0[8].getRow()));

        } while(false);

    }

    protected void processNext() throws java.io.IOException {
        while ( inputadapter_input_0.hasNext()) {
            InternalRow inputadapter_row_0 = (InternalRow) inputadapter_input_0.next();

            boolean inputadapter_isNull_0 = inputadapter_row_0.isNullAt(0);
            UTF8String inputadapter_value_0 = inputadapter_isNull_0 ?
                    null : (inputadapter_row_0.getUTF8String(0));

            deserializetoobject_doConsume_0(inputadapter_row_0, inputadapter_value_0, inputadapter_isNull_0);
            if (shouldStop()) return;
        }
    }

}

