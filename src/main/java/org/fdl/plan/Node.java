package org.fdl.plan;

public class Node {

    final private Node[] inputs;

    final private Node[] output;

    final private int stageId;

    private boolean isFinished;

    final private String className;

    public Node(int stageId, String className, Node[] inputs, Node[] output) {
        this.stageId = stageId;
        this.className = className;
        this.inputs = inputs;
        this.output = output;
    }

    public void run() {
        this.finishTask();
    }

    public Node[] getInputs() {
        return inputs;
    }

    public Node[] getOutput() {
        return output;
    }

    public int getStageId() {
        return stageId;
    }

    public String getClassName() {
        return className;
    }

    public void finishTask() {
        this.isFinished = true;
    }

    public boolean isFinished() {
        return isFinished;
    }
}
