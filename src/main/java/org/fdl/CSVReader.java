package org.fdl;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.Reader;
import java.util.ArrayList;
import java.util.List;


public class CSVReader {
    private String name;

    private ArrayList<String> readFiles = new ArrayList<>();

    public CSVReader(String name) {
        this.name = name;
    }

    public List<CSVRecord> readCSVRecords(String file_path) {
        try {
            BufferedReader br = new BufferedReader(new FileReader(file_path));
            CSVParser parser = CSVFormat.DEFAULT
                    .withDelimiter('|')
                    .parse(br);

            List<CSVRecord> records =  parser.getRecords();
//            br.close();
//            parser.close();
            this.addToReadFiles(file_path);

            return records;

        } catch (Exception e) {
            System.out.println(e);
        }
        return null;
    }

    public List<String> readHeaders(String file_path) {
        try {
            BufferedReader br = new BufferedReader(new FileReader(file_path));
            CSVParser parser = CSVFormat.DEFAULT
                    .withDelimiter('|')
                    .parse(br);

//            br.close();
//            parser.close();
            List<String> headers = parser.iterator().next().toList();

            return headers;
        } catch (Exception e) {
            System.out.println(e);
        }
        return null;
    }

    public ArrayList<String> getReadFiles() {
        return readFiles;
    }

    public void addToReadFiles(String fileName) {
        this.readFiles.add(fileName);

    }
}
