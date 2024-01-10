package org.fdl.operators;

import okhttp3.internal.Internal;
import org.apache.spark.sql.catalyst.InternalRow;
import org.jetbrains.annotations.NotNull;

import java.util.ArrayList;
import java.util.Iterator;

public abstract class Operator implements Iterable<InternalRow> {
}
