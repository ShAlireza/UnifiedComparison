device=$1
operation=$2
for i in $(seq 1 5)
do 
	mkdir -p benchmarks/${device}/${operation}
	rm -f gpu.metrics
	./tornado-run.sh $(pwd) /root/spark > benchmarks/${device}/${operation}/run${i}.log
	mv gpu.metrics benchmarks/${device}/${operation}/run${i}.gpu.metrics
done
