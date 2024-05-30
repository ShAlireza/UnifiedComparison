package org.fdl.operators.filter;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.Operator;
import org.fdl.operators.filter.expression.FilterExpression;
import org.jetbrains.annotations.NotNull;

import uk.ac.manchester.tornado.api.*;
import uk.ac.manchester.tornado.api.annotations.Parallel;

import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.runtime.TornadoRuntime;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.FloatArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import java.util.*;

public class Filter extends Operator {
    private ByteArray tornadoFilterResults = null;
    private int filterResultsIndex = 0;
    final private List<InternalRow> listInput;
    final private  int key;
    private float[] listInpuColumn;
    private boolean runCPU = false;
    private int resultCount = 0;
    private long executionTime = 0;
    private long tornadoDataGenerationTime = 0;
    private TornadoExecutionPlan executionPlan;

    public Filter(List<InternalRow> input, int key, boolean runCPU) {
        this.listInput = input;
        this.key = key;
        this.runCPU = runCPU;
        this.tornadoSetup();
    }

    public Filter(float[] input, int key,  boolean runCPU) {
        this.listInput = null;
        this.listInpuColumn = generateRandomData(input.length * 4);
        this.key = key;
        this.runCPU = runCPU;
        this.tornadoSetup();
    }

    public float[] generateRandomData(int size) {
        float[] data = new float[size];
        Random r = new Random();
        for (int i = 0; i < size; i++) {
            data[i] = r.nextFloat();
        }

        return data;
    }

    @Override
    public @NotNull Iterator<InternalRow> iterator() {
        this.filterResultsIndex = 0;
        return new FilterIterator();
    }

    public int rawFilter() {
        int count = 0;
        for (InternalRow row : this.listInput) {
            float value = row.getFloat(this.key);
            if (value > 104700) {
                count++;
            }
        }

        return count;
    }

    public static void tornadoFilter(FloatArray values, ByteArray bitmap) {
        for (@Parallel int i = 0; i < values.getSize(); i++) {
            if (values.get(i) > 104700) {
                bitmap.set(i, (byte) 1);
            } else {
                bitmap.set(i, (byte) 0);
            }
        }
    }

    public void tornadoSetup() {
        FloatArray values = new FloatArray(listInput.size());
        ByteArray bitmap = new ByteArray(listInput.size());

        long start = System.nanoTime();
        for (int i = 0; i < listInput.size(); i++) {
            values.set(i, listInput.get(i).getFloat(this.key));
        }
        long end = System.nanoTime();

        TornadoDevice device = TornadoRuntime.getTornadoRuntime().getBackend(0).getDevice(0);
        if (this.runCPU) {
            device = TornadoRuntime.getTornadoRuntime().getBackend(0).getDevice(1);
        }

        TaskGraph taskGraph = new TaskGraph("s0")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, values)
                .task("t0", Filter::tornadoFilter, values, bitmap)
                .transferToHost(DataTransferMode.EVERY_EXECUTION, bitmap);

        ImmutableTaskGraph immutableTaskGraph = taskGraph.snapshot();
        TornadoExecutionPlan executionPlan = new TornadoExecutionPlan(immutableTaskGraph);

        executionPlan.withDevice(device);
        executionPlan.withWarmUp();
        executionPlan.execute();

        this.executionPlan = executionPlan;

        this.tornadoFilterResults = bitmap;
        this.tornadoDataGenerationTime = (end - start);
    }

    @Override
    public void run() {
        long start = System.nanoTime();
        executionPlan.execute();
        this.executionTime = (System.nanoTime() - start);
//        java.util.Iterator<InternalRow> filterResults = this.iterator();

//        long x = System.nanoTime();
//        try {
//            while (filterResults.hasNext()) {
//                filterResults.next();
//                this.resultCount += 1;
//            }
//        } catch (NoSuchElementException e) {
//        }
//        this.executionTime = (System.nanoTime() - x);
    }

    public void validate() {
        int tornadoCount = 0;
        for (int i = 0; i < this.tornadoFilterResults.getSize(); i++) {
            if (this.tornadoFilterResults.get(i) == 1) {
               tornadoCount++;
            }
        }

        int realCount = rawFilter();

        if (tornadoCount == realCount)
            System.out.println(tornadoCount + " == " + realCount);
        else
            System.out.println(tornadoCount + " != " + realCount);
    }

    public ByteArray getTornadoFilterResults() {
        return tornadoFilterResults;
    }

    public int getResultCount() {
        return resultCount;
    }

    public double getExecutionTime() {
        return executionTime;
    }

    public void printExecutionTime() {
        System.out.println("Filter Generate results time: " + this.executionTime);
    }

    public void printTornadoDataGenerationTime() {
        System.out.println("Generate tornado data input time: " + this.tornadoDataGenerationTime);
    }

    public double getTornadoDataGenerationTime() {
        return tornadoDataGenerationTime;
    }

    private class FilterIterator implements Iterator<InternalRow> {

        @Override
        public boolean hasNext() {
            return filterResultsIndex < listInput.size();
        }

        @Override
        public InternalRow next() throws NoSuchElementException {
            while (filterResultsIndex < listInput.size()) {
                if (tornadoFilterResults.get(filterResultsIndex) == (byte) 1) {
                    return listInput.get(filterResultsIndex++);
                }
                filterResultsIndex++;
            }
            throw new NoSuchElementException("from filter operator");
        }
    }

}
