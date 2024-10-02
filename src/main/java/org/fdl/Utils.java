package org.fdl;

import io.netty.buffer.ByteBuf;
import org.apache.commons.lang3.SerializationUtils;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeProjection;
import org.apache.spark.sql.catalyst.expressions.UnsafeRow;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.types.*;
import uk.ac.manchester.tornado.api.TornadoBackend;
import uk.ac.manchester.tornado.api.TornadoRuntimeInterface;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.TornadoDeviceType;
import uk.ac.manchester.tornado.api.enums.TornadoVMBackendType;
import uk.ac.manchester.tornado.api.runtime.TornadoRuntime;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

import java.io.Serializable;
import java.lang.reflect.Array;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

public class Utils {

    public static byte[] reverseByteArray(byte[] array) {
        for(int i = 0; i < array.length / 2; i++)
        {
            byte temp = array[i];
            array[i] = array[array.length - i - 1];
            array[array.length - i - 1] = temp;
        }

        return array;
    }

    public static byte[] fieldToByteArray(InternalRow row, int fieldNumber, DataType dataType) {
        byte[] fieldBytes;
        if (dataType == DataTypes.StringType) {
            fieldBytes = row.getString(fieldNumber).getBytes();
        } else if (dataType == DataTypes.IntegerType) {
            ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES);
            buffer.putInt(row.getInt(fieldNumber));
            fieldBytes = buffer.array();
            reverseByteArray(fieldBytes);
        } else if (dataType == DataTypes.LongType) {
            ByteBuffer buffer = ByteBuffer.allocate(Long.BYTES);
            buffer.putLong(row.getLong(fieldNumber));
            fieldBytes = buffer.array();
            reverseByteArray(fieldBytes);
        } else if (dataType == DataTypes.DoubleType) {
            ByteBuffer buffer = ByteBuffer.allocate(Double.BYTES);
            buffer.putDouble(row.getDouble(fieldNumber));
            fieldBytes = buffer.array();
            reverseByteArray(fieldBytes);
        } else if (dataType == DataTypes.FloatType) {
            ByteBuffer buffer = ByteBuffer.allocate(Float.BYTES);
            buffer.putFloat(row.getFloat(fieldNumber));
            fieldBytes = buffer.array();
            reverseByteArray(fieldBytes);
        } else if (dataType == DataTypes.DateType) {
            ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES);
            buffer.putInt(row.getInt(fieldNumber));
            fieldBytes = buffer.array();
            reverseByteArray(fieldBytes);
        }
        else {
            fieldBytes = row.getBinary(fieldNumber);
        }

        return fieldBytes;
    }

    public static List<byte[]> rowToByteArray(InternalRow row, StructType schema, int fieldToBringFirst) {
        ArrayList<byte[]> bytes = new ArrayList<>(row.numFields());

        DataType dataType = schema.fields()[fieldToBringFirst].dataType();
        byte[] fieldBytes = Utils.fieldToByteArray(row, fieldToBringFirst, dataType);
        bytes.add(fieldBytes);

        for (int i = 0; i < schema.length(); i++) {
            if (i == fieldToBringFirst) {
                continue;
            }
            dataType = schema.fields()[i].dataType();
            fieldBytes = Utils.fieldToByteArray(row, i, dataType);
            bytes.add(fieldBytes);
        }

        return bytes;
    }

    public static List<byte[]> rowToByteArray(InternalRow row, StructType schema, int[] firstAndEndings, int index) {
        ArrayList<byte[]> bytes = new ArrayList<>(row.numFields());

        int byteIndex = 0;
        if (index != 0) {
            byteIndex = firstAndEndings[schema.length() * index * 2 - 1] + 1;
        }
        for (int i = 0; i < row.numFields(); i++) {
            firstAndEndings[schema.length() * index * 2 + i * 2] = byteIndex;

            DataType dataType = schema.fields()[i].dataType();
            byte[] fieldBytes = Utils.fieldToByteArray(row, i, dataType);
            bytes.add(fieldBytes);

            byteIndex += fieldBytes.length;
            firstAndEndings[schema.length() * index * 2 + i * 2 + 1] = byteIndex - 1;
        }

        return bytes;
    }

    public static List<byte[]> rowsToByteArray(List<InternalRow> rows, StructType schema, int fieldToBringFirst) {
        ArrayList<byte[]> bytes = new ArrayList<>(rows.size());
        for (InternalRow row : rows) {
            List<byte[]> rowBytes = Utils.rowToByteArray(row, schema, fieldToBringFirst);
            bytes.add(Utils.mergeByteArrays(rowBytes));
        }
        return bytes;
    }

    public static List<byte[]> rowsToByteArray(List<InternalRow> rows, StructType schema, int[] firstAndEndings) {
        ArrayList<byte[]> bytes = new ArrayList<>(rows.size());

        for (int i = 0; i < rows.size(); i++) {
            List<byte[]> rowBytes = Utils.rowToByteArray(rows.get(i), schema, firstAndEndings, i);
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
    public static int[] mergeByteArraysToIntArray(List<byte[]> byteArrays) {
//        long totalLength = byteArrays.stream().mapToLong(array -> array.length).sum() / 4;
        int totalLength = byteArrays.size() / 4;
        totalLength = totalLength * byteArrays.get(0).length;
        int[] result = new int[totalLength];
        byte[] extractedNumber = new byte[4];
        int currentIndex = 0;
        for (byte[] byteArray : byteArrays) {
            for (int i = 0; i < byteArray.length / 4; i++) {
                System.arraycopy(byteArray, i * 4, extractedNumber, 0, 4);
                reverseByteArray(extractedNumber);
                ByteBuffer wrapped = ByteBuffer.wrap(extractedNumber);
                result[currentIndex] = wrapped.getInt();
                currentIndex += 1;
            }
        }

        return result;
    }
    public static byte[] mergeByteArrays(List<byte[]> byteArrays, int[] startAndEndings) {
        int totalLength = byteArrays.stream().mapToInt(array -> array.length).sum();
        byte[] result = new byte[totalLength];

        int currentIndex = 0;
        for (int i = 0; i < byteArrays.size(); i++) {
            startAndEndings[2 * i] = currentIndex;

            System.arraycopy(byteArrays.get(i), 0, result, currentIndex, byteArrays.get(i).length);
            currentIndex += byteArrays.get(i).length;

            startAndEndings[2 * i + 1] = currentIndex - 1;
        }
        return result;
    }

    public static int getRowSize(InternalRow row, StructType schema) {
        return mergeByteArrays(Utils.rowToByteArray(row, schema, 0)).length;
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

    public static TornadoDevice getDevice(
            TornadoRuntimeInterface runtime,
            TornadoVMBackendType backendType,
            TornadoDeviceType deviceType
    ) throws Exception {
        TornadoBackend backend = Utils.getBackend(runtime, backendType);
        List<TornadoDevice> devices = backend.getAllDevices();

        for (TornadoDevice device :
                devices) {
            if (device.getDeviceType() == deviceType) {
                return device;
            }
        }
        throw new Exception("Device with type " + deviceType + " not found!");
    }

    public static TornadoDevice getDevice(TornadoRuntimeInterface runtime, int backendIndex, int deviceIndex) {
        return runtime.getBackend(backendIndex).getDevice(deviceIndex);
    }

    public static TornadoBackend getBackend(
            TornadoRuntimeInterface runtime,
            TornadoVMBackendType backendType
    ) throws Exception {
        int backends = runtime.getNumBackends();

        TornadoBackend backend;
        for (int i = 0; i < backends; i++) {
            backend = runtime.getBackend(i);
            if (backend.getBackendType() == backendType) {
                return backend;
            }
        }

        throw new Exception("OpenCL Backend didn't found!");
    }

    public static boolean isSorted(int[] values) {
        for (int i = 1; i < values.length; i++) {
            if (values[i] < values[i - 1]) {
                return false;
            }
        }
        return true;
    }

    public static boolean isSorted(long[] values) {
        for (int i = 1; i < values.length; i++) {
            if (values[i] < values[i - 1]) {
                return false;
            }
        }
        return true;
    }

    public static LongArray padding(LongArray input, int divisor, long value) {
        int baseSize = input.getSize();
        int remainder = baseSize % divisor;
        int size = remainder == 0 ? baseSize : (baseSize + divisor - remainder);

        System.out.println("In padding util function");
        System.out.println("base size: " + baseSize);
        System.out.println("remainder: " + remainder);
        System.out.println("divisor: " + divisor);
        System.out.println("size: " + size);
        LongArray inputWithPadding = new LongArray(size);

        for (int i = 0; i < baseSize; i++) {
            inputWithPadding.set(i, input.get(i));
        }

        for (int i = baseSize; i < size; i++) {
            inputWithPadding.set(i, value);
        }

        return inputWithPadding;
    }
}
