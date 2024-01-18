package org.fdl.operators.filter;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.filter.expression.FilterExpression;
import org.fdl.operators.scan.csv.CSVFileFormat;

import java.util.ArrayList;

public class FilterRunner<T extends Comparable<T>> {
    final private FilterExpression<T> filterExpression;
    final private CSVFileFormat[] csvFileFormats;

    public FilterRunner(CSVFileFormat[] csvFileFormats, FilterExpression<T> filterExpression) {
        this.filterExpression = filterExpression;
        this.csvFileFormats = csvFileFormats;
    }

    public Filter<T>[] run() {
        Filter<T>[] filters = new Filter[this.csvFileFormats.length];
        Thread[] threads = new Thread[this.csvFileFormats.length];

        for (int i = 0; i < this.csvFileFormats.length; i++) {
            filters[i] = new Filter<>(
                    csvFileFormats[i].getMaterializedData(),
                    filterExpression,
                    true
            );
            threads[i] = new Thread(filters[i]);
            threads[i].start();
        }

        for (Thread thread : threads) {
            try {
                thread.join();
            } catch (InterruptedException e) {
                System.out.println(e.getMessage());
            }
        }
        return filters;
    }

}
