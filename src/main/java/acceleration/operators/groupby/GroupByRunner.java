package acceleration.operators.groupby;

import org.apache.spark.sql.catalyst.InternalRow;

import java.util.List;

public class GroupByRunner {

    private final List<InternalRow> rows;
    private final int key;

    public GroupByRunner(List<InternalRow> rows, int key) {
        this.rows = rows;
        this.key = key;
    }

    public void run(boolean runCPU) {
        long start = System.nanoTime();
        GroupBy groupBy = new GroupBy(
                this.rows,
                this.key,
                runCPU
        );
        long totalTime = System.nanoTime() - start;

        groupBy.run();

        System.out.println("GroupBy execution time: " + groupBy.getExecutionTime());
        System.out.println("GroupBy total execution time: " + totalTime);
        System.out.println("GroupBy Tornado Data Generation time: " + groupBy.getTornadoDataGenerationTime());

//        groupBy.validate();
    }
}
