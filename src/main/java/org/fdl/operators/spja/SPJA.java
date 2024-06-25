package org.fdl.operators.spja;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.StructType;
import org.fdl.Config;
import org.fdl.Utils;
import org.fdl.operators.Operator;
import org.jetbrains.annotations.NotNull;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.common.Access;
import uk.ac.manchester.tornado.api.common.TornadoDevice;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.exceptions.TornadoExecutionPlanException;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

public class SPJA extends Operator {

    private final List<InternalRow> customer;
    private final List<InternalRow> orders;
    private final List<InternalRow> lineitem;
    private final StructType customerSchema;
    private final StructType ordersSchema;
    private final StructType lineitemSchema;
    private long executionTime;
    private TornadoExecutionPlan filtersExecutionPlan;
    private TornadoExecutionPlan joinsExecutionPlan;
    private IntArray results;
    private ByteArray filterLineitemResults;
    private ByteArray filterOrdersResults;
    private ByteArray filterCustomerResults;

    private List<InternalRow> filteredLineitem;
    private List<InternalRow> filteredOrders;
    private List<InternalRow> filteredCustomer;
    private long tornadoDataGenerationTime;

    public SPJA(
            List<InternalRow> customer,
            List<InternalRow> orders,
            List<InternalRow> lineitem,
            StructType customerSchema,
            StructType ordersSchema,
            StructType lineitemSchema,
            boolean runCPU
    ) {
        this.customer = customer;
        this.orders = orders;
        this.lineitem = lineitem;

        this.customerSchema = customerSchema;
        this.ordersSchema = ordersSchema;
        this.lineitemSchema = lineitemSchema;

        this.runCPU = runCPU;

        this.tornadoSetup();
    }


    private void tornadoSetup() {
        long start = System.nanoTime();

        byte[] customerBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.customer, this.customerSchema, 0)
        );

        byte[] ordersBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.orders, this.ordersSchema, 0)
        );

        byte[] lineitemBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.lineitem, this.lineitemSchema, 0)
        );

        ByteArray customerByteArray = ByteArray.fromArray(customerBytes);

        ByteArray ordersByteArray = ByteArray.fromArray(ordersBytes);

        ByteArray lineitemByteArray = ByteArray.fromArray(lineitemBytes);

        IntArray results = IntArray.fromElements(0);

        ByteArray filterLineitemResults = new ByteArray(this.lineitem.size());
        ByteArray filterOrdersResults = new ByteArray(this.orders.size());
        ByteArray filterCustomerResults = new ByteArray(this.customer.size());

        this.tornadoDataGenerationTime = System.nanoTime() - start;

        TornadoDevice device = this.getDevice();

        TaskGraph filterLineitemTG = new TaskGraph("s0")
                .transferToDevice(
                        DataTransferMode.EVERY_EXECUTION,
                        lineitemByteArray
                )
                .prebuiltTask("t0",
                        "filterLineitem",
                        Config.getInstance().getKernelsDir() + "/spja.cl",
                        new Object[]{lineitemByteArray, filterLineitemResults},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{lineitem.size()})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, filterLineitemResults);

        TaskGraph filterOrdersTG = new TaskGraph("s1")
                .transferToDevice(
                        DataTransferMode.EVERY_EXECUTION,
                        ordersByteArray
                )
                .prebuiltTask("t0",
                        "filterOrders",
                        Config.getInstance().getKernelsDir() + "/spja.cl",
                        new Object[]{ordersByteArray, filterOrdersResults},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{orders.size()})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, filterOrdersResults);

        TaskGraph filterCustomerTG = new TaskGraph("s2")
                .transferToDevice(
                        DataTransferMode.EVERY_EXECUTION,
                        customerByteArray
                )
                .prebuiltTask("t0",
                        "filterCustomer",
                        Config.getInstance().getKernelsDir() + "/spja.cl",
                        new Object[]{customerByteArray, filterCustomerResults},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{customer.size()})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, filterCustomerResults);


        try (
                TornadoExecutionPlan tempExecutionPlan = new TornadoExecutionPlan(
                        filterLineitemTG.snapshot(), filterOrdersTG.snapshot(), filterCustomerTG.snapshot()
                ).withDevice(device)
        ) {
            this.filtersExecutionPlan = tempExecutionPlan;
        } catch (TornadoExecutionPlanException e) {
            e.printStackTrace();
        }

        this.filtersExecutionPlan.withWarmUp();
        this.results = results;
        this.filterLineitemResults = filterLineitemResults;
        this.filterOrdersResults = filterOrdersResults;
        this.filterCustomerResults = filterCustomerResults;
    }

    private void runJoins() {
        TornadoDevice device = this.getDevice();

        byte[] ordersBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.filteredOrders, this.ordersSchema, 0)
        );
        ByteArray ordersByteArray = ByteArray.fromArray(ordersBytes);

        byte[] customerBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.filteredCustomer, this.customerSchema, 0)
        );
        ByteArray customerByteArray = ByteArray.fromArray(customerBytes);

        byte[] lineitemBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(this.filteredLineitem, this.lineitemSchema, 0)
        );
        ByteArray lineitemByteArray = ByteArray.fromArray(lineitemBytes);

        ByteArray joinCustomerOrderResult = new ByteArray(this.filteredOrders.size());

        TaskGraph joinCustomerOrdersTG = new TaskGraph("s3")
                .transferToDevice(
                        DataTransferMode.EVERY_EXECUTION,
                        customerByteArray, ordersByteArray
                )
                .prebuiltTask("t0",
                        "joinCustomerOrders",
                        Config.getInstance().getKernelsDir() + "/spja.cl",
                        new Object[]{customerByteArray, ordersByteArray, joinCustomerOrderResult},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{this.filteredCustomer.size(), this.filteredOrders.size()})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, joinCustomerOrderResult);

        try (
                TornadoExecutionPlan tempExecutionPlan = new TornadoExecutionPlan(
                        joinCustomerOrdersTG.snapshot()
                ).withDevice(device)
        ) {

            tempExecutionPlan.withWarmUp();

            tempExecutionPlan.execute();
        } catch (TornadoExecutionPlanException e) {
            e.printStackTrace();
        }

        ArrayList<InternalRow> updatedOrders = new ArrayList<>();
        for (int i = 0; i < joinCustomerOrderResult.getSize(); i++) {
            if (joinCustomerOrderResult.get(i) == 1) {
                updatedOrders.add(this.filteredOrders.get(i));
            }
        }

        System.out.println("First join result: " + updatedOrders.size());
//        this.validateJoinResult(
//                this.filteredOrders, this.filteredCustomer, 1, 0, updatedOrders.size()
//        );

        byte[] updatedOrdersBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(updatedOrders, this.ordersSchema, 0)
        );
        ByteArray updatedOrdersByteArray = ByteArray.fromArray(updatedOrdersBytes);

        ByteArray joinLineitemOrderResult = new ByteArray(this.filteredLineitem.size());

        TaskGraph joinLineitemOrdersTG = new TaskGraph("s4")
                .transferToDevice(
                        DataTransferMode.EVERY_EXECUTION,
                        lineitemByteArray, updatedOrdersByteArray
                )
                .prebuiltTask("t0",
                        "joinLineitemOrders",
                        Config.getInstance().getKernelsDir() + "/spja.cl",
                        new Object[]{lineitemByteArray, updatedOrdersByteArray, joinLineitemOrderResult},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{this.filteredLineitem.size(), updatedOrders.size()})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, joinLineitemOrderResult);

        try (
                TornadoExecutionPlan tempExecutionPlan = new TornadoExecutionPlan(
                        joinLineitemOrdersTG.snapshot()
                ).withDevice(device)
        ) {

            tempExecutionPlan.withWarmUp();

            tempExecutionPlan.execute();
        } catch (TornadoExecutionPlanException e) {
            e.printStackTrace();
        }

        ArrayList<InternalRow> updatedLineitem = new ArrayList<>();
        for (int i = 0; i < joinLineitemOrderResult.getSize(); i++) {
            if (joinLineitemOrderResult.get(i) == 1) {
                updatedLineitem.add(this.filteredLineitem.get(i));
            }
        }

        System.out.println("Final Join Result: " + updatedLineitem.size());

//        this.validateJoinResult(
//                this.filteredLineitem, updatedOrders, 0, 0, updatedLineitem.size()
//        );

        byte[] updatedLineitemBytes = Utils.mergeByteArrays(
                Utils.rowsToByteArray(updatedLineitem, this.lineitemSchema, 0)
        );
        ByteArray updatedLineitemByteArray = ByteArray.fromArray(updatedLineitemBytes);
        LongArray aggregationResult = LongArray.fromElements(0);

        TaskGraph aggregationTG = new TaskGraph("s5")
                .transferToDevice(
                        DataTransferMode.EVERY_EXECUTION,
                        updatedLineitemByteArray
                )
                .prebuiltTask("t0",
                        "aggregation",
                        Config.getInstance().getKernelsDir() + "/spja.cl",
                        new Object[]{updatedLineitemByteArray, aggregationResult},
                        new Access[]{Access.READ_WRITE, Access.READ_WRITE},
                        device,
                        new int[]{updatedLineitem.size()})
                .transferToHost(DataTransferMode.EVERY_EXECUTION, aggregationResult);

        try (
                TornadoExecutionPlan tempExecutionPlan = new TornadoExecutionPlan(
                        aggregationTG.snapshot()
                ).withDevice(device)
        ) {

            tempExecutionPlan.withWarmUp();

            tempExecutionPlan.execute();
        } catch (TornadoExecutionPlanException e) {
            e.printStackTrace();
        }

        System.out.println("Final result: " + aggregationResult.get(0));
        validateAggregation(updatedLineitem, aggregationResult.get(0));
    }

    private byte[] applyFilter(ByteArray filterResult, List<InternalRow> table, StructType tableSchema) {
        ArrayList<InternalRow> filteredRows = new ArrayList<>();
        for (int i = 0; i < table.size(); i++) {
            if (filterResult.get(i) == 1) {
                filteredRows.add(table.get(i));
            }
        }

        return Utils.mergeByteArrays(
                Utils.rowsToByteArray(filteredRows, tableSchema, 0)
        );
    }

    private List<InternalRow> applyFilter(ByteArray filterResult, List<InternalRow> table) {
        ArrayList<InternalRow> filteredRows = new ArrayList<>();
        for (int i = 0; i < table.size(); i++) {
            if (filterResult.get(i) == 1) {
                filteredRows.add(table.get(i));
            }
        }

        return filteredRows;
    }

    private void runFilter() {
        this.filtersExecutionPlan.execute();
        this.filteredLineitem = this.applyFilter(this.filterLineitemResults, this.lineitem);
        this.filteredOrders = this.applyFilter(this.filterOrdersResults, this.orders);
        this.filteredCustomer = this.applyFilter(this.filterCustomerResults, this.customer);
    }

    public void run() {
        long start = System.nanoTime();
        this.runFilter();
        this.runJoins();
        executionTime = System.nanoTime() - start;

        System.out.println("Results: ");
        System.out.println(this.results.get(0));

        validateLineitemFilter();
        validateOrdersFilter();
        validateCustomerFilter();
    }

    public void validateJoinResult(List<InternalRow> firstTable, List<InternalRow> secondTable, int firstKey, int secondKey, int tornadoResult) {
        int counter = 0;

        for (int i = 0; i < firstTable.size(); i++) {
            int firstValue = firstTable.get(i).getInt(firstKey);
            for (int j = 0; j < secondTable.size(); j++) {
                int secondValue = secondTable.get(j).getInt(secondKey);

                if (firstValue == secondValue) {
                    counter++;
                }
            }
        }

        System.out.println("CPU Join Result: " + counter);
        System.out.println("Tornado Join Result: " + tornadoResult);
    }

    public void validateAggregation(List<InternalRow> rows, long tornadoResult) {
        long result = 0;
        for (InternalRow row : rows) {
            result += (long) (row.getFloat(1) * (1 - row.getFloat(2)));
        }

        System.out.println("CPU Aggregation result: " + result);
        System.out.println("Tornado Aggregation result: " + tornadoResult);
    }

    public void validateLineitemFilter() {
        int counter = 0;
        for (int i = 0; i < this.filterLineitemResults.getSize(); i++) {
            if (this.filterLineitemResults.get(i) == 1)
                counter++;
        }
        System.out.println("Tornado Lineitem Filter Results: " + counter);
        counter = 0;
        for (int i = 0; i < this.lineitem.size(); i++) {
            if (this.lineitem.get(i).getInt(3) > 9204)
                counter++;
        }

        System.out.println("CPU Lineitem Filter Results: " + counter);
    }

    public void validateOrdersFilter() {
        int counter = 0;
        for (int i = 0; i < this.filterOrdersResults.getSize(); i++) {
            if (this.filterOrdersResults.get(i) == 1)
                counter++;
        }
        System.out.println("Tornado Orders Filter Results: " + counter);
        counter = 0;
        for (int i = 0; i < this.orders.size(); i++) {
            if (this.orders.get(i).getInt(2) < 9204)
                counter++;
        }

        System.out.println("CPU Orders Filter Results: " + counter);
    }


    public void validateCustomerFilter() {
        int counter = 0;
        for (int i = 0; i < this.filterCustomerResults.getSize(); i++) {
            if (this.filterCustomerResults.get(i) == 1)
                counter++;
        }
        System.out.println("Tornado Customer Filter Results: " + counter);
        counter = 0;
        for (int i = 0; i < this.customer.size(); i++) {
            if (this.customer.get(i).getInt(1) == 0)
                counter++;
        }

        System.out.println("CPU Customer Filter Results: " + counter);
    }

    public long getExecutionTime() {
        return executionTime;
    }

    public long getTornadoDataGenerationTime() {
        return tornadoDataGenerationTime;
    }

    @NotNull
    @Override
    public Iterator<InternalRow> iterator() {
        return null;
    }
}
