operation=$1
 for in $(seq 1 5); do 
	 mkdir -p benchmarks/v100/${operation}
	 rm -f gpu.metrics
	 ./tornado-run.sh $(pwd) /root/spark > benchmarks/v100/${operation}/run${i}.log
	 mv gpu.metrics benchmarks/v100/${operation}/run${i}.gpu.metrics
 done
