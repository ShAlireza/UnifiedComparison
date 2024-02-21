package org.fdl.operators.hashjoin;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.execution.joins.LongHashedRelation;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

public class HashJoinRunner {
    private final List<InternalRow> firstTable;
    private final List<InternalRow> secondTable;

    public HashJoinRunner(List<InternalRow> firstTable, List<InternalRow> secondTable) {
        this.firstTable = firstTable;
        this.secondTable = secondTable;
    }

    public void run() {
        HashedRelationAPI hashedRelationAPI = new HashedRelationAPI(firstTable);
        LongHashedRelation hashedRelation = hashedRelationAPI.getLongHashedRelation();

        HashJoin hashJoin = new HashJoin(hashedRelation, secondTable, 1);

        Iterator<InternalRow> hashJoinResults = hashJoin.iterator();
        try {
            while (hashJoinResults.hasNext()) {
                InternalRow row = hashJoinResults.next();
                System.out.println(row.getInt(0));
            }
        } catch (NoSuchElementException e) {
            System.out.println("HashJoin Finished!");
        }

    }
}

