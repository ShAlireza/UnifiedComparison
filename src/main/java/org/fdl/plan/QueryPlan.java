package org.fdl.plan;

import org.yaml.snakeyaml.Yaml;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.InputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Map;

public class QueryPlan {

    final private String classesDir;

    final private int numberOfStages;

    final private String queryPlanFile;

    final private ArrayList<Node> rootNodes;

    final private ArrayList<Node> nodes;

    final private Class<?>[] classes;

    final private String queryName;

    public QueryPlan(String classesDir, int numberOfStages, String queryPlanFile, String queryName) {
        this.classesDir = classesDir;
        this.numberOfStages = numberOfStages;
        this.queryPlanFile = queryPlanFile;
        this.rootNodes = new ArrayList<>();
        this.nodes = new ArrayList<>();
        this.classes = new Class[numberOfStages];
        this.queryName = queryName;

        this.loadClasses();
        this.initPlan();
    }

    public void runQuery() {
        for (Node node : this.rootNodes) {
            node.run();
        }
    }

    private void initPlan() {
        for (int i = 0; i < this.numberOfStages; i++) {
            Node node = new Node(i+1, this.classes[i]);
            this.addNode(node);
        }
        this.addNode(new Node(this.nodes.size() + 1, null));
        try {
            InputStream inputStream = new FileInputStream(this.queryPlanFile);

            Yaml yaml = new Yaml();
            Map<String, Map<Integer, Map<String, Object>>> data = yaml.load(inputStream);

            for (Integer key : data.get(this.queryName).keySet()) {
                Node currentNode = this.getNodeById(key);
                ArrayList<String> srcNodeIds = (ArrayList<String>) data.get(this.queryName).get(key).get("srcNodes");
                int sinkNodeId = Integer.parseInt((String) data.get(this.queryName).get(key).get("sinkNode"));
                boolean isStart = Boolean.parseBoolean((String)data.get(this.queryName).get(key).get("isStart"));
                String scanFile = (String) data.get(this.queryName).get(key).get("scan");

                for (String nodeId : srcNodeIds) {
                    currentNode.addSourceNode(this.getNodeById(Integer.parseInt(nodeId)));
                }
                currentNode.setSinkNode(this.getNodeById(sinkNodeId));
                if (isStart) {
                    currentNode.setAsStart();
                    this.rootNodes.add(currentNode);
                }
                currentNode.setScanFile(scanFile);
                System.out.println(currentNode);
            }

        } catch (FileNotFoundException e) {
            e.printStackTrace();
        }
    }

    private void loadClasses() {
        Path dirPath = Paths.get(this.classesDir);
        if (Files.isDirectory(dirPath)) {
            try {
                for (int i = 1; i <= this.numberOfStages; i++) {
                    String fileName = this.classesDir + "/GeneratedIteratorForCodegenStage" + i + ".class";
                    String className = "org.fdl.classes.GeneratedIteratorForCodegenStage" + i;
                    File classFile = new File(fileName);

                    URL classUrl = classFile.toURI().toURL();
                    URLClassLoader classLoader = new URLClassLoader(new URL[]{classUrl});


                    Class<?> loadedClass = classLoader.loadClass(className);

                    this.classes[i - 1] = loadedClass;
                }
            } catch (Exception e) {
                e.printStackTrace();
            }
        }
    }

    public void addNode(Node node) {
        this.nodes.add(node);
    }

    public Node getNodeById(int nodeId) {
        return this.nodes.get(nodeId - 1);
    }

    public String getQueryName() {
        return queryName;
    }

    public void findStagesFiles() {

    }

}
