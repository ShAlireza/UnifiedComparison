package org.fdl.operators.filter;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.filter.expression.FilterExpression;
import org.fdl.operators.scan.csv.CSVFileFormat;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

public class FilterRunner {
    final private List<InternalRow> rows;
    final private int key;

    public FilterRunner(List<InternalRow> rows, int key) {
        this.rows = rows;
        this.key = key;
    }

    public void run(boolean runCPU) {

        long start = System.nanoTime();
        Filter filter = new Filter(
                this.rows,
                this.key,
                runCPU
        );

        filter.run();
        long end = System.nanoTime();

        System.out.println("Total Filter time: " + (end - start));
        System.out.println("Total TornadoVM Data Generation time: " + filter.getTornadoDataGenerationTime());
        System.out.println("Total TornadoVM execution time: " + filter.getExecutionTime());

        filter.validate();
    }

//    public Filter<T>[] run() {
//        Filter<T>[] filters = new Filter[this.csvFileFormats.length];
//        Thread[] threads = new Thread[this.csvFileFormats.length];
//
//        for (int i = 0; i < this.csvFileFormats.length; i++) {
//            filters[i] = new Filter<>(
//                    csvFileFormats[i].getMaterializedData(),
////                    csvFileFormats[i].getColumn(),
//                    filterExpression,
//                    true
//            );
//            threads[i] = new Thread(filters[i]);
//            threads[i].setPriority(Thread.MAX_PRIORITY);
//        }
//
//        long mtFilterStart = System.nanoTime();
//        for (Thread thread : threads) {
//            thread.start();
//        }
//
//        for (Thread thread : threads) {
//            try {
//                thread.join();
//            } catch (InterruptedException e) {
//                System.out.println(e.getMessage());
//            }
//        }
//        long mtFilterTime = System.nanoTime() - mtFilterStart;
//        System.out.println("Filter Total Time MultiThread: " + mtFilterTime);
//        for (Filter f : filters) {
//            f.printExecutionTime();
//        }
//
//        return filters;
//    }

}
