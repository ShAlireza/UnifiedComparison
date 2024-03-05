package org.fdl;

import org.apache.commons.lang3.SerializationUtils;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.types.*;
import java.io.Serializable;
import java.util.ArrayList;

public class Utils {

    public static<T extends Serializable> byte[] toByteArray(T obj) {
        return SerializationUtils.serialize(obj);
    }
    public static byte[] rowToByteArray(InternalRow row, StructType schema) {
        ArrayList<byte[]> bytes = new ArrayList<>(row.numFields());
        for (int i = 0; i < row.numFields(); i++) {
            DataType dataType = schema.fields()[0].dataType();
            Object obj = row.get(i, dataType);

            Class objClass = typeMapping(dataType);

//            byte[] objectBytes = SerializationUtils.serialize((objClass)obj);
        }

        return null;
    }

    public static Class typeMapping(DataType dataType) {
        if (dataType == DataTypes.StringType) {
           return String.class;
        } else if (dataType == DataTypes.IntegerType) {
            return Integer.class;
        } else if (dataType == DataTypes.LongType) {
            return Long.class;
        } else if (dataType == DataTypes.DoubleType) {
            return Double.class;
        } else {
            return Byte.class;
        }
    }
}
