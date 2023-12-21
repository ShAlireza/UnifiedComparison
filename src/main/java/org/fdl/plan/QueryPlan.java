package org.fdl.plan;

public class QueryPlan {

    final private String classDir;

    final private int numberOfStages;

    final private Node[] rootNodes;

    public QueryPlan(String classDir, int numberOfStages, Node[] rootNodes) {
        this.classDir = classDir;
        this.numberOfStages = numberOfStages;
        this.rootNodes = rootNodes;
    }

    public void runQuery() {
        for (Node node : this.rootNodes) {
            node.start();
        }

    }

    public void findStagesFiles() {

    }

}
