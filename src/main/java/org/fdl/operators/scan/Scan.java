package org.fdl.operators.scan;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.Operator;
import org.fdl.operators.filter.Filter;
import org.jetbrains.annotations.NotNull;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

public class Scan extends Operator {
    private List<InternalRow> listInput;
    private int scanResultIndex;
    private boolean runCPU = false;
    private long executionTime;
    private long tornadoDataGenerationTime = 0;

    public Scan(List<InternalRow> listInput, boolean runCPU) {
        this.listInput = listInput;
        this.runCPU = runCPU;
    }

    public void tornadoSetup() {

    }

    @Override
    public void run() {
        Iterator<InternalRow> scanResults = this.iterator();

        long start = System.nanoTime();
        try {
            while (scanResults.hasNext()) {
                scanResults.next();
            }
        } catch (NoSuchElementException e) {

        }
       this.executionTime = (System.nanoTime() - start);
    }

    @Override
    public @NotNull Iterator<InternalRow> iterator() {
        this.scanResultIndex = 0;
        return new Scan.ScanIterator();
    }

    private class ScanIterator implements Iterator<InternalRow> {

        @Override
        public boolean hasNext() {
            return scanResultIndex < listInput.size();
        }

        @Override
        public InternalRow next() throws NoSuchElementException {
            if (scanResultIndex < listInput.size()) {
                return listInput.get(scanResultIndex++);
            }
            throw new NoSuchElementException("from scan operator");
        }
    }
}
