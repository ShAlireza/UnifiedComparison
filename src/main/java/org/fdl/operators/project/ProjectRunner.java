package org.fdl.operators.project;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.RunMode;
import org.fdl.operators.nestedloopjoin.NestedLoopJoin;
import org.fdl.operators.scan.csv.CSVFileFormat;

import java.util.List;

public class ProjectRunner {
    private final List<InternalRow> listInput;
    private final byte[] tableInBytes;
    private final int rowSize;

    public ProjectRunner(
            List<InternalRow> listInput,
            byte[] tableInBytes,
            int rowSize
    ) {
        this.listInput = listInput;
        this.tableInBytes = tableInBytes;
        this.rowSize = rowSize;
    }

    public void run(RunMode runMode) {
        switch (runMode) {
            case MULTICORE -> runProject(true);
            case DEVICE -> runProject(false);
            default -> System.out.println("Default!");
        }
    }

    public void runProject(boolean runCPU) {
        Project projector = new Project(
                listInput,
                tableInBytes,
                rowSize,
                runCPU
        );

        long start = System.nanoTime();
        projector.run();
        long projectTime = System.nanoTime() - start;


        System.out.println("Total Project time: " + projectTime);
        System.out.println("Total TornadoVM Data Generation time: " + projector.getTornadoDataGenerationTime());
        System.out.println("Total TornadoVM execution time: " + projector.getExecutionTime());
    }
}
