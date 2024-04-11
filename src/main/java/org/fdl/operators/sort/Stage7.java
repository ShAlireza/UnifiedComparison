package org.fdl.operators.sort;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.UnsafeRow;
import org.apache.spark.sql.catalyst.plans.logical.Sort;
import scala.collection.Iterator;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class Stage7 extends org.apache.spark.sql.execution.BufferedRowIterator {
    private Object[] references;
    private ArrayList<Iterator<InternalRow>> inputTable;
    private ArrayList<InternalRow> outputTable;
    private boolean needToSort;
    private UnsafeExternalRowSorter unsafeExternalRowSorter;
    private org.apache.spark.executor.TaskMetrics taskMetrics;
    private Iterator<InternalRow>  sortedIterator;
    private Iterator<InternalRow> inputAdapter;

    private final int sortKey;
//    private List<UnsafeRow> result;

    public Stage7(Object[] references, int sortKey, ArrayList<Iterator<InternalRow>> inputTable) {
        this.references = references;
        this.sortKey = sortKey;
        this.inputTable = inputTable;

        this.outputTable = new ArrayList<InternalRow>();

        // TODO: do I need these?
        inputAdapter  = inputTable.get(0);
        needToSort = true;
    }

    public void init(int index) {
//        partitionIndex = index;

        // TODO: do I need these?
        needToSort = true;
        inputAdapter = inputTable.get(0);
        unsafeExternalRowSorter = ((SortExec) references[0]).createSorter();



//        result = new ArrayList<UnsafeRow>();
    }

    public void addToSorter() {
        while ( inputAdapter.hasNext() ) {
            InternalRow inputAdapterRow = (InternalRow) inputAdapter.next();

            try {
                unsafeExternalRowSorter.insertRow((UnsafeRow) inputAdapterRow);
            } catch (Exception e) {
                throw new RuntimeException("Error while adding row to sorter", e);
            }

        }
    }

    // Save the outputRow in result
    public void processNext(List<UnsafeRow> result) {
        if (needToSort) {
            addToSorter();
            try {
                sortedIterator =  unsafeExternalRowSorter.sort();
            } catch (Exception e) {
                throw new RuntimeException("Error while sorting", e);
            }

            needToSort = false;
        }

        while (sortedIterator.hasNext()) {
            UnsafeRow outputRow = (UnsafeRow) sortedIterator.next();
            result.add(outputRow);
            //            append(outputRow);

            if (shouldStop()) {
                return;
            }
        }
    }


    @Override
    public void init(int index, Iterator<InternalRow>[] iters) {

    }

    @Override
    protected void processNext() throws IOException {

    }
}
