package org.fdl.classes;

// codegenStageId=2
final class GeneratedIteratorForCodegenStage2 extends org.apache.spark.sql.execution.BufferedRowIterator {
    private Object[] references;
    private scala.collection.Iterator[] inputs;
    private scala.collection.Iterator inputadapter_input_0;
    private boolean serializefromobject_resultIsNull_0;
    private boolean serializefromobject_resultIsNull_1;
    private boolean serializefromobject_resultIsNull_2;
    private boolean serializefromobject_resultIsNull_3;
    private boolean serializefromobject_resultIsNull_4;
    private boolean serializefromobject_resultIsNull_5;
    private boolean serializefromobject_resultIsNull_6;
    private boolean serializefromobject_resultIsNull_7;
    private java.lang.String[] mapelements_mutableStateArray_0 = new java.lang.String[9];
    private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] deserializetoobject_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[9];
    private java.lang.String[][] mapelements_mutableStateArray_1 = new java.lang.String[1][];

    public GeneratedIteratorForCodegenStage2(Object[] references) {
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
        deserializetoobject_mutableStateArray_0[6] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(16, 256);
        deserializetoobject_mutableStateArray_0[7] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(16, 256);
        deserializetoobject_mutableStateArray_0[8] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(2, 0);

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
        main.scala.Lineitem mapelements_value_6 = null;
        mapelements_mutableStateArray_1[0] = mapelements_expr_0_1;

        mapelements_isNull_6 = false;
        if (!mapelements_isNull_6) {
            Object mapelements_funcResult_1 = null;
            mapelements_funcResult_1 = ((scala.Function1) references[1] /* literal */).apply(mapelements_mutableStateArray_1[0]);

            if (mapelements_funcResult_1 != null) {
                mapelements_value_6 = (main.scala.Lineitem) mapelements_funcResult_1;
            } else {
                mapelements_isNull_6 = true;
            }

        }

        serializefromobject_doConsume_0(mapelements_value_6, mapelements_isNull_6);

    }

    private void serializefromobject_doConsume_0(main.scala.Lineitem serializefromobject_expr_0_0, boolean serializefromobject_exprIsNull_0_0) throws java.io.IOException {
        do {
            serializefromobject_resultIsNull_4 = false;

            if (!serializefromobject_resultIsNull_4) {
                if (serializefromobject_exprIsNull_0_0) {
                    throw new NullPointerException(((java.lang.String) references[14] /* errMsg */));
                }
                boolean serializefromobject_isNull_54 = true;
                java.lang.String serializefromobject_value_54 = null;
                serializefromobject_isNull_54 = false;
                if (!serializefromobject_isNull_54) {
                    Object serializefromobject_funcResult_4 = null;
                    serializefromobject_funcResult_4 = serializefromobject_expr_0_0.l_receiptdate();

                    if (serializefromobject_funcResult_4 != null) {
                        serializefromobject_value_54 = (java.lang.String) serializefromobject_funcResult_4;
                    } else {
                        serializefromobject_isNull_54 = true;
                    }

                }
                serializefromobject_resultIsNull_4 = serializefromobject_isNull_54;
                mapelements_mutableStateArray_0[5] = serializefromobject_value_54;
            }

            boolean serializefromobject_isNull_53 = serializefromobject_resultIsNull_4;
            UTF8String serializefromobject_value_53 = null;
            if (!serializefromobject_resultIsNull_4) {
                serializefromobject_value_53 = org.apache.spark.unsafe.types.UTF8String.fromString(mapelements_mutableStateArray_0[5]);
            }

            boolean filter_value_2 = !serializefromobject_isNull_53;
            if (!filter_value_2) continue;

            serializefromobject_resultIsNull_3 = false;

            if (!serializefromobject_resultIsNull_3) {
                if (serializefromobject_exprIsNull_0_0) {
                    throw new NullPointerException(((java.lang.String) references[13] /* errMsg */));
                }
                boolean serializefromobject_isNull_49 = true;
                java.lang.String serializefromobject_value_49 = null;
                serializefromobject_isNull_49 = false;
                if (!serializefromobject_isNull_49) {
                    Object serializefromobject_funcResult_3 = null;
                    serializefromobject_funcResult_3 = serializefromobject_expr_0_0.l_commitdate();

                    if (serializefromobject_funcResult_3 != null) {
                        serializefromobject_value_49 = (java.lang.String) serializefromobject_funcResult_3;
                    } else {
                        serializefromobject_isNull_49 = true;
                    }

                }
                serializefromobject_resultIsNull_3 = serializefromobject_isNull_49;
                mapelements_mutableStateArray_0[4] = serializefromobject_value_49;
            }

            boolean serializefromobject_isNull_48 = serializefromobject_resultIsNull_3;
            UTF8String serializefromobject_value_48 = null;
            if (!serializefromobject_resultIsNull_3) {
                serializefromobject_value_48 = org.apache.spark.unsafe.types.UTF8String.fromString(mapelements_mutableStateArray_0[4]);
            }

            boolean filter_value_5 = !serializefromobject_isNull_48;
            if (!filter_value_5) continue;

            boolean filter_value_6 = false;
            filter_value_6 = serializefromobject_value_53.compare(serializefromobject_value_48) > 0;
            if (!filter_value_6) continue;

            ((org.apache.spark.sql.execution.metric.SQLMetric) references[18] /* numOutputRows */).add(1);

            // common sub-expressions

            if (serializefromobject_exprIsNull_0_0) {
                throw new NullPointerException(((java.lang.String) references[4] /* errMsg */));
            }
            boolean serializefromobject_isNull_9 = true;
            long serializefromobject_value_9 = -1L;
            serializefromobject_isNull_9 = false;
            if (!serializefromobject_isNull_9) {
                serializefromobject_value_9 = serializefromobject_expr_0_0.l_suppkey();
            }
            if (serializefromobject_exprIsNull_0_0) {
                throw new NullPointerException(((java.lang.String) references[2] /* errMsg */));
            }
            boolean serializefromobject_isNull_1 = true;
            long serializefromobject_value_1 = -1L;
            serializefromobject_isNull_1 = false;
            if (!serializefromobject_isNull_1) {
                serializefromobject_value_1 = serializefromobject_expr_0_0.l_orderkey();
            }
            deserializetoobject_mutableStateArray_0[8].reset();

            deserializetoobject_mutableStateArray_0[8].zeroOutNullBytes();

            deserializetoobject_mutableStateArray_0[8].write(0, serializefromobject_value_9);

            deserializetoobject_mutableStateArray_0[8].write(1, serializefromobject_value_1);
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

