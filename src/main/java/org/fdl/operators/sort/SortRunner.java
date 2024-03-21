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
    private final ArrayList<UnsafeRow> sortInput;
    private final StructType schema;

    public SortRunner(ArrayList<UnsafeRow> sortInput, StructType schema) {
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

        sort.run();

        List<UnsafeRow> print = sort.getOutputRow();
//        for (int i = 0; i < 2000; i++) {
//            System.out.println(print.get(i).getLong(1));
//        }
//        sort.getOutputRow().forEach(System.out::println);
        System.out.println("Sort time: " + sort.getExecutionTime());
    }
}
