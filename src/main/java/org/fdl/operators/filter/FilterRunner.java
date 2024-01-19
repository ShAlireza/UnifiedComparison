package org.fdl.operators.filter;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.filter.expression.FilterExpression;
import org.fdl.operators.scan.csv.CSVFileFormat;

import java.util.ArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

public class FilterRunner<T extends Comparable<T>> {
    final private FilterExpression<T> filterExpression;
    final private CSVFileFormat[] csvFileFormats;

    public FilterRunner(CSVFileFormat[] csvFileFormats, FilterExpression<T> filterExpression) {
        this.filterExpression = filterExpression;
        this.csvFileFormats = csvFileFormats;
    }

    public Filter<T>[] run(ExecutorService threadPool) {
        Filter<T>[] filters = new Filter[this.csvFileFormats.length];
        Thread[] threads = new Thread[this.csvFileFormats.length];
        Future[] futures = new Future[this.csvFileFormats.length];

        for (int i = 0; i < this.csvFileFormats.length; i++) {
            filters[i] = new Filter<>(
                    csvFileFormats[i].getMaterializedData(),
                    filterExpression,
                    true
            );
            futures[i] = threadPool.submit(filters[i]);
//            threads[i] = new Thread(filters[i]);
//            threads[i].start();
        }

        for (Future future : futures) {
            try {
                future.get();
            } catch (InterruptedException | ExecutionException e) {
                System.out.println(e.getMessage());
            }
        }
        return filters;
    }

}
