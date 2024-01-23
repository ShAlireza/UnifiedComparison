package org.fdl.partitioner;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.util.UUID;

public class Partition implements Runnable {
    final private String fileName;

    final private String directoryName;
    final private String[] lines;
    final private String partitionedFileName;
    final private int start;
    final private int end;
    final private boolean hasHeader;

    public Partition(String fileName, String directoryName, String[] lines, int start, int end, boolean hasHeader) {
        this.fileName = fileName;
        this.directoryName = directoryName;
        this.lines = lines;
        this.partitionedFileName = this.generatePartitionedFileName();
        this.start = start;
        this.end = end;
        this.hasHeader = hasHeader;
    }

    @Override
    public void run() {
       boolean written = this.writeToFile();
       if (!written) {
           System.out.println("Data write failed!");
       }
    }

    public boolean writeToFile() {
        try (BufferedWriter writer = new BufferedWriter(new FileWriter(
                this.directoryName + this.partitionedFileName))) {
            if (this.hasHeader) {
                writer.write(this.lines[0]);
                writer.newLine();
            }
            for (int i = this.start; i < this.end; i++) {
                writer.write(this.lines[i]);
                writer.newLine();
            }
            writer.flush();
            System.out.println("Partition " + this.partitionedFileName + " written successfully");
        } catch (IOException e) {
            System.out.println(e.getMessage());
            return false;
        }

        return true;
    }

    private String generatePartitionedFileName() {
        return this.fileName + UUID.randomUUID() + ".partition";
    }

    public String getPartitionedFileName() {
        return this.partitionedFileName;
    }
}
