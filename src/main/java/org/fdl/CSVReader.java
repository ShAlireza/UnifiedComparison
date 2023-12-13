package org.fdl;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.Reader;
import java.util.List;


public class CSVReader {
    private String name;

    public CSVReader(String name) {
        this.name = name;
    }

    public List<CSVRecord> readCSVRecords(String file_path) {
        try {
            BufferedReader br = new BufferedReader(new FileReader(file_path));
            CSVParser parser = CSVFormat.DEFAULT
                    .withDelimiter('|')
                    .parse(br);

            return parser.getRecords();
        } catch (Exception e) {
            System.out.println(e);
        }
        return null;
    }

}
