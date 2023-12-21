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

public class Node{

    final private Node[] sourceNodes;

    final private Node sinkNode;

    final private int stageId;

    final private String className;

    final private String packageName = "org.fdl.classes";
    final private ArrayList<InternalRow> generatedRows;

    final private String classDir;

    final Class<?> loadedClass;

    private Object[] references;
    private boolean finished;

    final public boolean isFinalNode;

    public Node(
            int stageId,
            Node[] sourceNodes,
            Node sinkNode,
            Class<?> loadedClass,
            boolean isFinalNode
    ) {
        this.stageId = stageId;
        this.sourceNodes = sourceNodes;
        this.sinkNode = sinkNode;
        this.generatedRows = new ArrayList<>();
        this.loadedClass = loadedClass;
        this.isFinalNode = isFinalNode;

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
        Iterator<InternalRow>[] iterators = new Iterator[this.getSourceNodes().length];

        for (int i = 0; i < this.getSourceNodes().length; i++) {
            iterators[i] = JavaConverters.asScalaIterator(this.getSourceNodes()[i].getGeneratedRows().iterator());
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

    public Node[] getSourceNodes() {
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
}
