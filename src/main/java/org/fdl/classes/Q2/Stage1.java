package org.fdl.classes;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.unsafe.types.UTF8String;

// codegenStageId=1
final class GeneratedIteratorForCodegenStage1 extends org.apache.spark.sql.execution.BufferedRowIterator {
  private Object[] references;
  private scala.collection.Iterator[] inputs;
  private scala.collection.Iterator inputadapter_input_0;
  private org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[] filter_mutableStateArray_0 = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter[1];

  public GeneratedIteratorForCodegenStage1() {
    // this.references = references;
  }

  public void init(int index, scala.collection.Iterator[] inputs) {
    partitionIndex = index;
    this.inputs = inputs;
    inputadapter_input_0 = inputs[0];
    filter_mutableStateArray_0[0] = new org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter(16, 160);

  }

  protected void processNext() throws java.io.IOException {
    while ( inputadapter_input_0.hasNext()) {
      InternalRow inputadapter_row_0 = (InternalRow) inputadapter_input_0.next();

      do {
        boolean inputadapter_isNull_3 = inputadapter_row_0.isNullAt(3);
        int inputadapter_value_3 = inputadapter_isNull_3 ?
        -1 : (inputadapter_row_0.getInt(3));

        boolean filter_value_2 = !inputadapter_isNull_3;
        if (!filter_value_2) continue;

        boolean filter_value_3 = false;
        filter_value_3 = inputadapter_value_3 < 3;
        if (!filter_value_3) continue;

        // ((org.apache.spark.sql.execution.metric.SQLMetric) references[0] /* numOutputRows */).add(1);

        boolean inputadapter_isNull_0 = inputadapter_row_0.isNullAt(0);
        int inputadapter_value_0 = inputadapter_isNull_0 ?
        -1 : (inputadapter_row_0.getInt(0));
        boolean inputadapter_isNull_1 = inputadapter_row_0.isNullAt(1);
        int inputadapter_value_1 = inputadapter_isNull_1 ?
        -1 : (inputadapter_row_0.getInt(1));
        boolean inputadapter_isNull_2 = inputadapter_row_0.isNullAt(2);
        int inputadapter_value_2 = inputadapter_isNull_2 ?
        -1 : (inputadapter_row_0.getInt(2));
        boolean inputadapter_isNull_4 = inputadapter_row_0.isNullAt(4);
        int inputadapter_value_4 = inputadapter_isNull_4 ?
        -1 : (inputadapter_row_0.getInt(4));
        boolean inputadapter_isNull_5 = inputadapter_row_0.isNullAt(5);
        double inputadapter_value_5 = inputadapter_isNull_5 ?
        -1.0 : (inputadapter_row_0.getDouble(5));
        boolean inputadapter_isNull_6 = inputadapter_row_0.isNullAt(6);
        double inputadapter_value_6 = inputadapter_isNull_6 ?
        -1.0 : (inputadapter_row_0.getDouble(6));
        boolean inputadapter_isNull_7 = inputadapter_row_0.isNullAt(7);
        double inputadapter_value_7 = inputadapter_isNull_7 ?
        -1.0 : (inputadapter_row_0.getDouble(7));
        boolean inputadapter_isNull_8 = inputadapter_row_0.isNullAt(8);
        UTF8String inputadapter_value_8 = inputadapter_isNull_8 ?
        null : (inputadapter_row_0.getUTF8String(8));
        boolean inputadapter_isNull_9 = inputadapter_row_0.isNullAt(9);
        UTF8String inputadapter_value_9 = inputadapter_isNull_9 ?
        null : (inputadapter_row_0.getUTF8String(9));
        boolean inputadapter_isNull_10 = inputadapter_row_0.isNullAt(10);
        int inputadapter_value_10 = inputadapter_isNull_10 ?
        -1 : (inputadapter_row_0.getInt(10));
        boolean inputadapter_isNull_11 = inputadapter_row_0.isNullAt(11);
        int inputadapter_value_11 = inputadapter_isNull_11 ?
        -1 : (inputadapter_row_0.getInt(11));
        boolean inputadapter_isNull_12 = inputadapter_row_0.isNullAt(12);
        int inputadapter_value_12 = inputadapter_isNull_12 ?
        -1 : (inputadapter_row_0.getInt(12));
        boolean inputadapter_isNull_13 = inputadapter_row_0.isNullAt(13);
        UTF8String inputadapter_value_13 = inputadapter_isNull_13 ?
        null : (inputadapter_row_0.getUTF8String(13));
        boolean inputadapter_isNull_14 = inputadapter_row_0.isNullAt(14);
        UTF8String inputadapter_value_14 = inputadapter_isNull_14 ?
        null : (inputadapter_row_0.getUTF8String(14));
        boolean inputadapter_isNull_15 = inputadapter_row_0.isNullAt(15);
        UTF8String inputadapter_value_15 = inputadapter_isNull_15 ?
        null : (inputadapter_row_0.getUTF8String(15));
        filter_mutableStateArray_0[0].reset();

        filter_mutableStateArray_0[0].zeroOutNullBytes();

        if (inputadapter_isNull_0) {
          filter_mutableStateArray_0[0].setNullAt(0);
        } else {
          filter_mutableStateArray_0[0].write(0, inputadapter_value_0);
        }

        if (inputadapter_isNull_1) {
          filter_mutableStateArray_0[0].setNullAt(1);
        } else {
          filter_mutableStateArray_0[0].write(1, inputadapter_value_1);
        }

        if (inputadapter_isNull_2) {
          filter_mutableStateArray_0[0].setNullAt(2);
        } else {
          filter_mutableStateArray_0[0].write(2, inputadapter_value_2);
        }

        filter_mutableStateArray_0[0].write(3, inputadapter_value_3);

        if (inputadapter_isNull_4) {
          filter_mutableStateArray_0[0].setNullAt(4);
        } else {
          filter_mutableStateArray_0[0].write(4, inputadapter_value_4);
        }

        if (inputadapter_isNull_5) {
          filter_mutableStateArray_0[0].setNullAt(5);
        } else {
          filter_mutableStateArray_0[0].write(5, inputadapter_value_5);
        }

        if (inputadapter_isNull_6) {
          filter_mutableStateArray_0[0].setNullAt(6);
        } else {
          filter_mutableStateArray_0[0].write(6, inputadapter_value_6);
        }

        if (inputadapter_isNull_7) {
          filter_mutableStateArray_0[0].setNullAt(7);
        } else {
          filter_mutableStateArray_0[0].write(7, inputadapter_value_7);
        }

        if (inputadapter_isNull_8) {
          filter_mutableStateArray_0[0].setNullAt(8);
        } else {
          filter_mutableStateArray_0[0].write(8, inputadapter_value_8);
        }

        if (inputadapter_isNull_9) {
          filter_mutableStateArray_0[0].setNullAt(9);
        } else {
          filter_mutableStateArray_0[0].write(9, inputadapter_value_9);
        }

        if (inputadapter_isNull_10) {
          filter_mutableStateArray_0[0].setNullAt(10);
        } else {
          filter_mutableStateArray_0[0].write(10, inputadapter_value_10);
        }

        if (inputadapter_isNull_11) {
          filter_mutableStateArray_0[0].setNullAt(11);
        } else {
          filter_mutableStateArray_0[0].write(11, inputadapter_value_11);
        }

        if (inputadapter_isNull_12) {
          filter_mutableStateArray_0[0].setNullAt(12);
        } else {
          filter_mutableStateArray_0[0].write(12, inputadapter_value_12);
        }

        if (inputadapter_isNull_13) {
          filter_mutableStateArray_0[0].setNullAt(13);
        } else {
          filter_mutableStateArray_0[0].write(13, inputadapter_value_13);
        }

        if (inputadapter_isNull_14) {
          filter_mutableStateArray_0[0].setNullAt(14);
        } else {
          filter_mutableStateArray_0[0].write(14, inputadapter_value_14);
        }

        if (inputadapter_isNull_15) {
          filter_mutableStateArray_0[0].setNullAt(15);
        } else {
          filter_mutableStateArray_0[0].write(15, inputadapter_value_15);
        }
        append((filter_mutableStateArray_0[0].getRow()));

      } while(false);
      if (shouldStop()) return;
    }
  }

}

