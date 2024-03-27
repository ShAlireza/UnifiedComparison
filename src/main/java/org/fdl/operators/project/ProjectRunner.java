package org.fdl.operators.project;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.operators.RunMode;

import java.util.List;

public class ProjectRunner {
    private final List<InternalRow> listInput;
    private final byte[] tableInBytes;
    private final int rowSize;

    private final int projectStartIndex;
    private final int projectSize;

    public ProjectRunner(
            List<InternalRow> listInput,
            byte[] tableInBytes,
            int rowSize,
            int projectStartIndex,
            int projectSize
    ) {
        this.listInput = listInput;
        this.tableInBytes = tableInBytes;
        this.rowSize = rowSize;
        this.projectStartIndex = projectStartIndex;
        this.projectSize = projectSize;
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
                projectStartIndex,
                projectSize,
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
