package org.fdl.classes.Q4;

// codegenStageId=6
final class GeneratedIteratorForCodegenStage6 extends org.apache.spark.sql.execution.BufferedRowIterator {
    private Object[] references;
    private scala.collection.Iterator[] inputs;
    private scala.collection.Iterator inputadapter_input_0;
    private boolean serializefromobject_resultIsNull_0;
    private org.apache.spark.sql.execution.joins.LongHashedRelation bhj_relation_0;
    private java.lang.String[] mapelements_mutableStateArray_0 = new java.lang.String[2];
    private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] deserializetoobject_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[10];
    private java.lang.String[][] mapelements_mutableStateArray_1 = new java.lang.String[1][];

    public GeneratedIteratorForCodegenStage6(Object[] references) {
        this.references = references;
    }

    public void init(int index, scala.collection.Iterator[] inputs) {
        partitionIndex = index;
        this.inputs = inputs;
        wholestagecodegen_init_0_0();
        wholestagecodegen_init_0_1();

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

    private void wholestagecodegen_init_0_1() {
        deserializetoobject_mutableStateArray_0[8] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(4, 32);
        deserializetoobject_mutableStateArray_0[9] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(2, 32);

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
        main.scala.Supplier mapelements_value_6 = null;
        mapelements_mutableStateArray_1[0] = mapelements_expr_0_1;

        mapelements_isNull_6 = false;
        if (!mapelements_isNull_6) {
            Object mapelements_funcResult_1 = null;
            mapelements_funcResult_1 = ((scala.Function1) references[1] /* literal */).apply(mapelements_mutableStateArray_1[0]);

            if (mapelements_funcResult_1 != null) {
                mapelements_value_6 = (main.scala.Supplier) mapelements_funcResult_1;
            } else {
                mapelements_isNull_6 = true;
            }

        }

        serializefromobject_doConsume_0(mapelements_value_6, mapelements_isNull_6);

    }

    private void serializefromobject_doConsume_0(main.scala.Supplier serializefromobject_expr_0_0, boolean serializefromobject_exprIsNull_0_0) throws java.io.IOException {
        // common sub-expressions

        if (serializefromobject_exprIsNull_0_0) {
            throw new NullPointerException(((java.lang.String) references[4] /* errMsg */));
        }
        boolean serializefromobject_isNull_10 = true;
        long serializefromobject_value_10 = -1L;
        serializefromobject_isNull_10 = false;
        if (!serializefromobject_isNull_10) {
            serializefromobject_value_10 = serializefromobject_expr_0_0.s_nationkey();
        }

        // generate join key for stream side

        // find matches from HashedRelation
        UnsafeRow bhj_buildRow_0 = serializefromobject_isNull_10 ? null: (UnsafeRow)bhj_relation_0.getValue(serializefromobject_value_10);
        if (bhj_buildRow_0 != null) {
            {
                ((org.apache.spark.sql.execution.metric.SQLMetric) references[6] /* numOutputRows */).add(1);

                // common sub-expressions

                if (serializefromobject_exprIsNull_0_0) {
                    throw new NullPointerException(((java.lang.String) references[2] /* errMsg */));
                }
                boolean serializefromobject_isNull_1 = true;
                long serializefromobject_value_1 = -1L;
                serializefromobject_isNull_1 = false;
                if (!serializefromobject_isNull_1) {
                    serializefromobject_value_1 = serializefromobject_expr_0_0.s_suppkey();
                }
                serializefromobject_resultIsNull_0 = false;

                if (!serializefromobject_resultIsNull_0) {
                    if (serializefromobject_exprIsNull_0_0) {
                        throw new NullPointerException(((java.lang.String) references[3] /* errMsg */));
                    }
                    boolean serializefromobject_isNull_6 = true;
                    java.lang.String serializefromobject_value_6 = null;
                    serializefromobject_isNull_6 = false;
                    if (!serializefromobject_isNull_6) {
                        Object serializefromobject_funcResult_0 = null;
                        serializefromobject_funcResult_0 = serializefromobject_expr_0_0.s_name();

                        if (serializefromobject_funcResult_0 != null) {
                            serializefromobject_value_6 = (java.lang.String) serializefromobject_funcResult_0;
                        } else {
                            serializefromobject_isNull_6 = true;
                        }

                    }
                    serializefromobject_resultIsNull_0 = serializefromobject_isNull_6;
                    mapelements_mutableStateArray_0[1] = serializefromobject_value_6;
                }

                boolean serializefromobject_isNull_5 = serializefromobject_resultIsNull_0;
                UTF8String serializefromobject_value_5 = null;
                if (!serializefromobject_resultIsNull_0) {
                    serializefromobject_value_5 = org.apache.spark.unsafe.types.UTF8String.fromString(mapelements_mutableStateArray_0[1]);
                }
                deserializetoobject_mutableStateArray_0[9].reset();

                deserializetoobject_mutableStateArray_0[9].zeroOutNullBytes();

                deserializetoobject_mutableStateArray_0[9].write(0, serializefromobject_value_1);

                if (serializefromobject_isNull_5) {
                    deserializetoobject_mutableStateArray_0[9].setNullAt(1);
                } else {
                    deserializetoobject_mutableStateArray_0[9].write(1, serializefromobject_value_5);
                }
                append((deserializetoobject_mutableStateArray_0[9].getRow()));

            }
        }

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

    private void wholestagecodegen_init_0_0() {
        inputadapter_input_0 = inputs[0];
        deserializetoobject_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
        deserializetoobject_mutableStateArray_0[1] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);

        deserializetoobject_mutableStateArray_0[2] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
        deserializetoobject_mutableStateArray_0[3] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
        deserializetoobject_mutableStateArray_0[4] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
        deserializetoobject_mutableStateArray_0[5] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(1, 32);
        deserializetoobject_mutableStateArray_0[6] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(3, 32);
        deserializetoobject_mutableStateArray_0[7] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(3, 32);

        bhj_relation_0 = ((org.apache.spark.sql.execution.joins.LongHashedRelation) ((org.apache.spark.broadcast.TorrentBroadcast) references[5] /* broadcast */).value()).asReadOnlyCopy();
        incPeakExecutionMemory(bhj_relation_0.estimatedSize());

    }

}
