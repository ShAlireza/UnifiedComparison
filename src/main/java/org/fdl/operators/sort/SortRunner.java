package org.fdl.operators.sort;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.*;
import org.apache.spark.sql.catalyst.expressions.SortOrder;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.types.StructType;

import scala.collection.JavaConverters;
import scala.collection.Seq;

import javax.swing.*;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

public class SortRunner {

//    private StructType schema;
    private final Iterator<InternalRow> sortInput;
    private final int sortKey;

    public SortRunner(Iterator<InternalRow> sortInput, int sortKey) {
        this.sortInput = sortInput;
        this.sortKey = sortKey;
    }

//    public Iterator<InternalRow> sort() {
//        SortExec sortExec = new SortExec(
//                [],
//                false,
//                schema,
//                null
//        );
//
//        return null;
//    }

    public void run() {
        // TODO: what should I use for the parameters of SortExec?
        Iterator<SortOrder> tmp = new Iterator<SortOrder>() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public SortOrder next() {
                return null;
            }
        };
//        Seq<SortOrder> sortOrder = JavaConverters.asScalaIteratorConverter(tmp).asScala().toSeq();
        boolean global = false;
        StructType schema = null;
        SparkPlan child = null;

//        org.fdl.operators.sort.SortOrder tmp1 = new org.fdl.operators.sort.SortOrder();

//        SortOrder sortOrder = SortOrder$.MODULE$.sortNullsLast();

//        Seq[SortOrder] sortOrder = SortOrder$.MODULE$.seq();

//        SortOrder sortOrder = new SortOrder(
//                null,
//                null,
//                null, null
//        );



        SortExec sorter = new SortExec(
                SortOrder$.MODULE$.seq(),
                global,
                schema,
                child
        );

        Sort sort = new Sort(
                sortInput,
                sortKey,
                 sorter
        );

        long startTime = System.nanoTime();
        sort.run();
        long sortTime = System.nanoTime() - startTime;
    }
}
