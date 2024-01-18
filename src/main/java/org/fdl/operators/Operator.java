package org.fdl.operators;

import org.apache.spark.sql.catalyst.InternalRow;

public abstract class Operator implements Iterable<InternalRow>, Runnable {
    @Override
    public void run() {
    }
}
