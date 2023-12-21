package org.fdl.plan;

import org.apache.spark.sql.catalyst.InternalRow;
import scala.collection.Iterator;
import scala.collection.JavaConverters;

import java.io.File;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;

public class Node extends Thread{

    private ArrayList<Node> sourceNodes;

    private Node sinkNode;

    final private int stageId;

    final private String className;

    private String packageName = "org.fdl.classes";
    final private ArrayList<InternalRow> generatedRows;

    final private String classDir;

    final Class<?> loadedClass;

    private Object[] references;
    private boolean finished;

    private boolean isStart;

    private String scanFile;

    public Node(
            int stageId,
            Class<?> loadedClass
    ) {
        this.stageId = stageId;
        this.generatedRows = new ArrayList<>();
        this.loadedClass = loadedClass;

        this.sourceNodes = new ArrayList<>();
        this.isStart = false;

        // TODO Delete these variables if loaded class works
        this.className = "";
        this.classDir = "";
    }

    public Node(
            int stageId,
            Class<?> loadedClass,
            String packageName
    ) {
        this.stageId = stageId;
        this.generatedRows = new ArrayList<>();
        this.loadedClass = loadedClass;
        this.packageName = packageName;

        this.sourceNodes = new ArrayList<>();
        this.isStart = false;

        // TODO Delete these variables if loaded class works
        this.className = "";
        this.classDir = "";
    }
    private void addRow(InternalRow row) {
        this.generatedRows.add(row);
    }

    public void run() {
//        Class<?> loadedClass = loadClass();
        Iterator<InternalRow>[] inputs = this.inputsFromSourceNodes();

        try {
            if (loadedClass != null) {
                Constructor<?> constructor = loadedClass.getConstructor(Object[].class);
                constructor.setAccessible(true);
                Object instance = constructor.newInstance(references);

                Method init = loadedClass.getMethod("init", int.class, scala.collection.Iterator[].class);
                init.setAccessible(true);
                init.invoke(instance, 0, inputs);

                Method processNext = loadedClass.getDeclaredMethod("processNext");
                processNext.setAccessible(true);

                Method next = loadedClass.getMethod("next");
                next.setAccessible(true);

                long start = System.nanoTime();
                while (true) {
                    processNext.invoke(instance);
                    try {
                        InternalRow row = (InternalRow) next.invoke(instance);
                        this.addRow(row);
                    } catch (InvocationTargetException e) {
                        System.out.println("Extracted all results of class: " + loadedClass.getName());
                        break;
                    }
                }
                long end = System.nanoTime();

                System.out.println("Total execution time in microseconds: " + (end - start) / 1000);
            }
        } catch (NoSuchMethodException | IllegalAccessException | InvocationTargetException |
                 InstantiationException e) {
            e.printStackTrace();
        }

        synchronized (this.getSinkNode()) {
            this.finishTask();
            if (this.getSinkNode().sourceNodesFinished()) {
                this.getSinkNode().run();
            }
        }
    }

    private Class<?> loadClass() {
        Path dirPath = Paths.get(this.classDir);
        if (Files.isDirectory(dirPath)) {
            try {
                String fileName = this.classDir + "/" + this.className + ".class";
                String className = this.packageName + "." + this.className;
                File classFile = new File(fileName);

                URL classUrl = classFile.toURI().toURL();
                URLClassLoader classLoader = new URLClassLoader(new URL[]{classUrl});


                return classLoader.loadClass(className);
            } catch (Exception e) {
                e.printStackTrace();
            }
        }
        return null;
    }

    private Iterator<InternalRow>[] inputsFromSourceNodes() {
        Iterator<InternalRow>[] iterators = new Iterator[this.getSourceNodes().size()];

        for (int i = 0; i < this.getSourceNodes().size(); i++) {
            iterators[i] = JavaConverters.asScalaIterator(this.getSourceNodes().get(i).getGeneratedRows().iterator());
        }
        return iterators;
    }

    public boolean sourceNodesFinished() {
        for (Node node : this.getSourceNodes()) {
            if (!node.isFinished()) {
                return false;
            }
        }
        return true;
    }

    public ArrayList<InternalRow> getGeneratedRows() {
        return generatedRows;
    }

    public void addSourceNode(Node node) {
        this.sourceNodes.add(node);
    }

    public void setSinkNode(Node node) {
        this.sinkNode = node;
    }

    public ArrayList<Node> getSourceNodes() {
        return sourceNodes;
    }

    public Node getSinkNode() {
        return sinkNode;
    }

    public int getStageId() {
        return stageId;
    }

    public String getClassName() {
        return this.className;
    }

    public void finishTask() {
        this.finished = true;
    }

    public boolean isFinished() {
        return this.finished;
    }

    public String getClassDir() {
        return classDir;
    }

    public void setReferences(Object[] references) {
        this.references = references;
    }

    public void setAsStart() {
        this.isStart = true;
    }

    public boolean isStart() {
        return this.isStart;
    }

    public void setScanFile(String fileName) {
        this.scanFile = fileName;
    }

    @Override
    public boolean equals(Object obj) {
        if (obj.getClass() != this.getClass()) {
            return false;
        }
        final Node other = (Node) obj;
        return this.stageId == other.stageId;
    }

    public boolean isFinalNode() {
        return this.getSinkNode() == null;
    }

    public ArrayList<Integer> srcNodeIds() {
        ArrayList<Integer> ids = new ArrayList<>();
        for (Node node : this.getSourceNodes()) {
            ids.add(node.stageId);
        }
        return ids;
    }
    @Override
    public String toString() {
        return "Src Nodes: " + this.srcNodeIds() + "\n"
                + "Sink Node: " + this.sinkNode.stageId + "\n"
                + "Class Name: " + this.loadedClass.getName() + "\n"
                + "Scan File: " + this.scanFile + "\n"
                + "isStart: " + this.isStart() + "\n";
    }
}
