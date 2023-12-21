package org.fdl.classes;

import com.google.common.collect.Lists;

import org.apache.spark.sql.catalyst.InternalRow;
import org.fdl.plan.Node;
import org.fdl.plan.QueryPlan;
import org.yaml.snakeyaml.Yaml;
import scala.collection.Iterator;
import scala.collection.JavaConverters;

import java.io.*;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Map;

public class Runner {

    private final String classesDir;

    private final int numberOfStages;

    private final Class<?>[] classes;

    public Runner(String classesDir) {
        this.classesDir = classesDir;
        this.numberOfStages = this.findNumberOfStages();
        this.classes = new Class[this.numberOfStages];
    }

    public Runner(String classesDir, int numberOfStages) {
        this.classesDir = classesDir;
        this.numberOfStages = numberOfStages;
        this.classes = new Class[this.numberOfStages];
    }

    private int findNumberOfStages() {
        Path dirPath = Paths.get(this.classesDir);
        String fileExtension = ".class";

        int stages = 0;
        if (Files.isDirectory(dirPath)) {
            try {
                DirectoryStream<Path> stream = Files.newDirectoryStream(dirPath);
                for (Path entry : stream) {
                    if (entry.getFileName().toString().endsWith(fileExtension)) {
                        stages += 1;
                    }
                }
            } catch (IOException e) {
                e.printStackTrace();
            }
        } else {
            System.out.println("Path is not a directory!");
        }

        return stages;
    }

    public ArrayList<InternalRow> run(String queryPlanFile) {
        this.loadClasses();

        QueryPlan queryPlan = new QueryPlan(this.classesDir, this.numberOfStages, queryPlanFile, "query21");

        for (Class<?> loadedClass : this.classes) {

        }
        return null;
    }


    public ArrayList<InternalRow> run(Iterator<InternalRow>[] inputs) throws Exception {
        this.loadClasses();

        Iterator<InternalRow>[] tempInputs = inputs;

        long totalExecutionTime = 0;

        for (Class<?> loadedClass : this.classes) {

            Constructor<?> constructor = loadedClass.getConstructor();
            constructor.setAccessible(true);
            Object instance = constructor.newInstance();

            Method init = loadedClass.getMethod("init", int.class, scala.collection.Iterator[].class);
            init.setAccessible(true);
            init.invoke(instance, 0, tempInputs);

            Method processNext = loadedClass.getDeclaredMethod("processNext");
            processNext.setAccessible(true);

            Method next = loadedClass.getMethod("next");
            next.setAccessible(true);

            ArrayList<InternalRow> rows = new ArrayList<>();

            long start = System.nanoTime();
            while (true) {
                processNext.invoke(instance);
                try {
                    InternalRow row = (InternalRow) next.invoke(instance);
                    rows.add(row.copy());
                } catch (InvocationTargetException e) {
                    System.out.println("Extracted all results of class: " + loadedClass.getName());
                    break;
                }
            }
            long end = System.nanoTime();

            totalExecutionTime += (end - start);

            Iterator<InternalRow> resultsIterator = JavaConverters.asScalaIterator(rows.iterator());
            tempInputs = new Iterator[]{resultsIterator};
        }

        System.out.println("Total execution time in microseconds: " + totalExecutionTime / 1000);

        return Lists.newArrayList(JavaConverters.asJavaIterator(tempInputs[0]));
    }

    public void loadClasses() {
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

    public String getClassesDir() {
        return classesDir;
    }

    public Class<?>[] getClasses() {
        return this.classes;
    }
}
