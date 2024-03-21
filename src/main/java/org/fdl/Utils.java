package org.fdl;

import io.netty.buffer.ByteBuf;
import org.apache.commons.lang3.SerializationUtils;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeProjection;
import org.apache.spark.sql.catalyst.expressions.UnsafeRow;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.types.*;
import java.io.Serializable;
import java.lang.reflect.Array;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

public class Utils {

    public static List<byte[]> rowToByteArray(InternalRow row, StructType schema) {
        ArrayList<byte[]> bytes = new ArrayList<>(row.numFields());
        for (int i = 0; i < row.numFields(); i++) {
            DataType dataType = schema.fields()[i].dataType();
            byte[] fieldBytes;
            if (dataType == DataTypes.StringType) {
                fieldBytes = row.getString(i).getBytes();
            } else if (dataType == DataTypes.IntegerType) {
                ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES);
                buffer.putInt(row.getInt(i));
                fieldBytes = buffer.array();
            } else if (dataType == DataTypes.LongType) {
                ByteBuffer buffer = ByteBuffer.allocate(Long.BYTES);
                buffer.putLong(row.getLong(i));
                fieldBytes = buffer.array();
            } else if (dataType == DataTypes.DoubleType) {
                ByteBuffer buffer = ByteBuffer.allocate(Double.BYTES);
                buffer.putDouble(row.getDouble(i));
                fieldBytes = buffer.array();
            } else if (dataType == DataTypes.FloatType) {
                ByteBuffer buffer = ByteBuffer.allocate(Float.BYTES);
                buffer.putFloat(row.getFloat(i));
                fieldBytes = buffer.array();
            } else {
                fieldBytes = row.getBinary(i);
            }
            bytes.add(fieldBytes);
        }

        return bytes;
    }

    public static List<byte[]> rowsToByteArray(List<InternalRow> rows, StructType schema) {
        ArrayList<byte[]> bytes = new ArrayList<>(rows.size());
        for (InternalRow row : rows) {
            List<byte[]> rowBytes = Utils.rowToByteArray(row, schema);
            bytes.add(Utils.mergeByteArrays(rowBytes));
        }
        return bytes;
    }

    public static byte[] mergeByteArrays(List<byte[]> byteArrays) {
        int totalLength = byteArrays.stream().mapToInt(array -> array.length).sum();
        byte[] result = new byte[totalLength];

        int currentIndex = 0;
        for (byte[] byteArray : byteArrays) {
            System.arraycopy(byteArray, 0, result, currentIndex, byteArray.length);
            currentIndex += byteArray.length;
        }

        return result;
    }

    public static int getRowSize(InternalRow row, StructType schema) {
        return mergeByteArrays(Utils.rowToByteArray(row, schema)).length;
    }

//    public static UnsafeRow toUnsafeRow(InternalRow row, StructType schema) {
//        byte[] rowBytes = mergeByteArrays(rowToByteArray(row, schema));
//        UnsafeRow unsafeRow = new UnsafeRow(row.numFields());
//        unsafeRow.pointTo(rowBytes, rowBytes.length);
//
//        return unsafeRow;
//    }

    public static UnsafeRow toUnsafeRow(InternalRow row, StructType schema) {
        UnsafeProjection unsafeProjection = UnsafeProjection.create(schema);
        return unsafeProjection.apply(row);
    }

    public static ArrayList<UnsafeRow> toUnsafeRows(ArrayList<InternalRow> rows, StructType schema) {
        UnsafeProjection unsafeProjection = UnsafeProjection.create(schema);
        ArrayList<UnsafeRow> result = new ArrayList<>();
        for (InternalRow row : rows) {
            result.add(unsafeProjection.apply(row).copy());
        }
        return result;
    }

}
