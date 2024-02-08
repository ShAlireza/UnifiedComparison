#! /bin/bash

RESULTS_DIR="filterMTProfilingResults"
PARTITIONER_DIR="/root/Partitioner"

mkdir -p $RESULTS_DIR

for threads in $(seq 1 40); do
	mkdir -p $RESULTS_DIR/$threads
	bash $PARTITIONER_DIR/java-run.sh lineitem.tbl $threads
	rm -rf data/partitioned/lineitem/*
	mv *.partition data/partitioned/lineitem/
	for i in $(seq 1 5); do
		bash java-run.sh > $RESULTS_DIR/$threads/run${i}.log
	done
done
