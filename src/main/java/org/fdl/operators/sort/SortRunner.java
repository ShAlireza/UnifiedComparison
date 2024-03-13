package org.fdl.operators.sort;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.*;
import org.apache.spark.sql.catalyst.expressions.SortOrder;
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.SparkPlan$;
import org.apache.spark.sql.types.StructType;

import scala.collection.JavaConverters;
import scala.collection.immutable.Seq;

import javax.swing.*;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

public class SortRunner {

//    private StructType schema;
    private final scala.collection.Iterator<InternalRow> sortInput;
    private final StructType schema;

    public SortRunner(scala.collection.Iterator<InternalRow> sortInput, StructType schema) {
        this.sortInput = sortInput;
        this.schema = schema;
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
//        Iterator<SortOrder> tmp = new Iterator<SortOrder>() {
//            @Override
//            public boolean hasNext() {
//                return false;
//            }
//
//            @Override
//            public SortOrder next() {
//                return null;
//            }
//        };
//        Seq<SortOrder> sortOrder = JavaConverters.asScalaIteratorConverter(tmp).asScala().toSeq();
        boolean global = false;
//        SparkPlan child = ;

        SortExec sorter = new SortExec(
                (Seq<SortOrder>) SortOrder$.MODULE$.seq(),
                global,
                this.schema
        );

        Sort sort = new Sort(
                this.sortInput,
                this.schema,
                 sorter
        );

        long startTime = System.nanoTime();
        sort.run();
        long sortTime = System.nanoTime() - startTime;
        System.out.println("Sort time: " + sortTime);
    }
}
