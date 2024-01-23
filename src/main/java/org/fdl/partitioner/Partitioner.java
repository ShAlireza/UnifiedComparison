package org.fdl.partitioner;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;

public class Partitioner {
    final private String fileName;
    final private String directoryName;
    final private int partitionsCount;
    final private boolean hasHeader;

    public Partitioner(String fileName, String directoryName) {
        this(fileName, directoryName, Runtime.getRuntime().availableProcessors(), false);
    }

    public Partitioner(String fileName, String directoryName, int partitionsCount) {
        this(fileName, directoryName, partitionsCount, false);
    }

    public Partitioner(String fileName, String directoryName, boolean hasHeader) {
        this(fileName, directoryName, Runtime.getRuntime().availableProcessors(), hasHeader);
    }

    public Partitioner(String fileName, String directoryName, int partitionsCount, boolean hasHeader) {
        this.fileName = fileName;
        this.directoryName = directoryName;
        this.partitionsCount = partitionsCount;
        this.hasHeader = hasHeader;
    }

    public void run() {
        try {
            List<String> lines = Files.readAllLines(Paths.get(this.directoryName + this.fileName));
            System.out.println("Lines count " + lines.size());
            String[] linesArray = lines.toArray(new String[0]);

            int linesPerPartition = lines.size() / this.partitionsCount;
            Thread[] threads = new Thread[this.partitionsCount];

            for (int i = 0; i < this.partitionsCount; i++) {
                Partition partition;
                if (this.hasHeader && i == 0) {
                    partition = new Partition(
                            this.fileName,
                            this.directoryName,
                            linesArray,
                            i * linesPerPartition,
                            (i + 1) * linesPerPartition,
                            false
                    );
                } else {
                    partition = new Partition(
                            this.fileName,
                            this.directoryName,
                            linesArray,
                            i * linesPerPartition,
                            (i + 1) * linesPerPartition,
                            this.hasHeader
                    );
                }
                Thread thread = new Thread(partition);

                thread.start();

                threads[i] = thread;
            }

            for (Thread thread : threads) {
               thread.join();
            }
            lines = null;
            System.gc();

        } catch (IOException | InterruptedException e) {
            System.out.println(e.getMessage());
            for (StackTraceElement element : e.getStackTrace()) {
                System.out.println(element.toString());
            }
        }
    }
}
