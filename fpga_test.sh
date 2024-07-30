#!/bin/bash

set -e

POSSIBLE_DEVICES=("cpu" "gpu" "fpga")
SPARK_DOWNLOAD_URL="https://dlcdn.apache.org/spark/spark-3.5.1/spark-3.5.1-bin-hadoop3.tgz"
SPARK_FOLDER_NAME="spark-3.5.1-bin-hadoop3"
TPCH_DBGEN_REPO="https://github.com/electrum/tpch-dbgen.git"
TPCH_DBGEN_FOLDER="tpch-dbgen"
TORNADOVM_REPO="https://github.com/ShAlireza/TornadoVM"
TORNADOVM_FOLDER="TornadoVM"

CURRENT_DATETIME=$(date +"%Y%m%d_%H%M%S")



PROJECT_ROOT=$(pwd)
SPARK_ROOT=$(pwd)"/spark"
TORNADO_CLASSPATH="$PROJECT_ROOT/src/main/java/org/fdl/classes:$PROJECT_ROOT/target/classes:$SPARK_ROOT/jars/antlr-runtime-3.5.2.jar:$SPARK_ROOT/jars/antlr4-runtime-4.9.3.jar:$SPARK_ROOT/jars/gson-2.2.4.jar:$SPARK_ROOT/jars/guava-14.0.1.jar:$SPARK_ROOT/jars/kryo-shaded-4.0.2.jar:$SPARK_ROOT/jars/log4j-1.2-api-2.20.0.jar:$SPARK_ROOT/jars/log4j-api-2.20.0.jar:$SPARK_ROOT/jars/log4j-core-2.20.0.jar:$SPARK_ROOT/jars/log4j-slf4j2-impl-2.20.0.jar:$SPARK_ROOT/jars/opencsv-2.3.jar:$SPARK_ROOT/jars/scala-collection-compat_2.12-2.7.0.jar:$SPARK_ROOT/jars/scala-compiler-2.12.18.jar:$SPARK_ROOT/jars/scala-library-2.12.18.jar:$SPARK_ROOT/jars/scala-parser-combinators_2.12-2.3.0.jar:$SPARK_ROOT/jars/scala-reflect-2.12.18.jar:$SPARK_ROOT/jars/scala-xml_2.12-2.1.0.jar:$SPARK_ROOT/jars/shims-0.9.45.jar:$SPARK_ROOT/jars/slf4j-api-2.0.7.jar:$SPARK_ROOT/jars/snakeyaml-2.0.jar:$SPARK_ROOT/jars/snakeyaml-engine-2.6.jar:$SPARK_ROOT/jars/spark-catalyst_2.12-3.5.1.jar:$SPARK_ROOT/jars/spark-common-utils_2.12-3.5.1.jar:$SPARK_ROOT/jars/spark-core_2.12-3.5.1.jar:$SPARK_ROOT/jars/spark-sql_2.12-3.5.1.jar:$SPARK_ROOT/jars/spark-sql-api_2.12-3.5.1.jar:$SPARK_ROOT/jars/spark-unsafe_2.12-3.5.1.jar:$SPARK_ROOT/jars/univocity-parsers-2.9.1.jar:$SPARK_ROOT/jars/commons-io-2.13.0.jar:$SPARK_ROOT/jars/json4s-ast_2.12-3.7.0-M11.jar:$SPARK_ROOT/jars/hadoop-client-api-3.3.4.jar:$SPARK_ROOT/jars/hadoop-shaded-guava-1.1.1.jar:$SPARK_ROOT/jars/spark-network-common_2.12-3.5.1.jar:$SPARK_ROOT/jars/hadoop-client-runtime-3.3.4.jar:$SPARK_ROOT/jars/commons-logging-1.1.3.jar"
#JVM_OPTIONS="-Dtornado.fpga.conf.file=$PROJECT_ROOT/aws-fpga.conf -Dtornado.recover.bailout=False -Xms30g -Xmx30g -Dfile.encoding=UTF-8 -Dsun.stdout.encoding=UTF-8 -Dsun.stderr.encoding=UTF-8"

OPERATORS=(
  "scan lineitem"
  "filter lineitem 1"
  "project lineitem 4 4"
  "sort lineitem 1"
  "groupby lineitem 1"
  "aggregation lineitem 1"
  "nestedloopjoin lineitem supplier 1 0"
  "sortmergejoin supplier lineitem 0 1"
  "hashjoin supplier lineitem 0 1 100000"
  "spja"
  "compute"
  "memory"
)


OPERATORS=(
  "filter lineitem 1"
)

RUN_CPU=true

DEVICE="fpga"
SF=1
EPOCHS=1
FPGA_BOARD="u55c"
DEVICE_ID="0:5"

usage () {
   # Display Help
   echo "Setups TornadoVM and runs all tests for given device."
   echo
   echo "Syntax: run_tests.sh -d DEVICE -s SCALE_FACTOR [-h]"
   echo "options:"
   echo "d     Target device"
   echo "s     Scale factor for TPCH tables"
   echo "e     Epochs to run test for each operator"
   echo "f     FPGA board for test (u55c, u280, u250, aws-fpga)"
   echo "i     Device index"
   echo "h     Print this Help."
   echo
}



setup_spark () {
  if [ ! -d $(pwd)"/spark" ]; then
    if [ ! -f $SPARK_FOLDER_NAME".tgz" ]; then
      wget $SPARK_DOWNLOAD_URL
    fi
    tar -xzf $SPARK_FOLDER_NAME".tgz"
    mv $SPARK_FOLDER_NAME spark
  fi
}


setup_tpch_dbgen () {
  if [ ! -d $(pwd)"/$TPCH_DBGEN_FOLDER" ]; then
    git clone $TPCH_DBGEN_REPO
    rm -rf $TPCH_DBGEN_REPO/.git
  fi
  cd $TPCH_DBGEN_FOLDER
  make
  cd ..
}

setup_tpch_tables () {
  # if [ ! -f $(pwd)"/data/lineitem.tbl" ] || [ ! -f $(pwd)"/data/supplier.tbl" ]; then
    rm -f data/*.tbl
    cd $TPCH_DBGEN_FOLDER
    ./dbgen -s $SF -f
    cd ..
    mv $TPCH_DBGEN_FOLDER/*.tbl data/
    cd data/
    bash add_column_names.sh
    python3 mutate_columns.py
    cd ..
  # fi
}

setup_tornadovm () {
  if [ ! -d $(pwd)"/$TORNADOVM_FOLDER" ]; then
    git clone $TORNADOVM_REPO
  fi
  cd $TORNADOVM_FOLDER
  git checkout develop
  if [ ! -f $(pwd)"/setvars.sh" ]; then
    ./bin/tornadovm-installer --jdk jdk21 --backend opencl
  fi
  source setvars.sh
  cd ..
}

setup_ported_spark() {
  mvn compile
  source .env
}

setup () {
  echo "Setup Spark dependencies."
  setup_spark

  echo "Clone and build TPCH dbgen repo."
  setup_tpch_dbgen

  echo "Generate TPCH tables for scale factor of $SF."
  #setup_tpch_tables

  echo "Installing TornadoVM."
  setup_tornadovm
  
  echo "Building Ported-Spark."
  setup_ported_spark
}

while getopts "d:s:e:f:i:h" opt; do
  case $opt in
    d)
      DEVICE=$OPTARG
      ;;
    s)
      SF=$OPTARG
      ;;
    e)
      EPOCHS=$OPTARG
      ;;
    f)
      FPGA_BOARD=$OPTARG
      ;;
    i)
      echo $OPTARG
      DEVICE_ID="$OPTARG"
      ;;
    h)
      usage
      exit 0
      ;;
    \?)
      echo "Invalid option" >&2
      usage
      exit 1
      ;;
    :)
      echo "Invalid option: -$OPTARG requires an argument" 1>&2
      usage
      exit 1
      ;;
  esac
done

case "$DEVICE" in
  "cpu"|"gpu"|"fpga")
    ;;
  *)
    echo "Device should be in the (cpu, gpu, fpga) list."
    exit 1
    ;;
esac

if [ $DEVICE != "cpu" ]; then
  RUN_CPU=false

fi

TESTS_RESULTS_DIR="tests_${DEVICE}_${CURRENT_DATETIME}_${FPGA_BOARD}_${DEVICE_ID}"
mkdir $TESTS_RESULTS_DIR

JVM_OPTIONS="-Ds0.t0.device=${DEVICE_ID} \
-Dtornado.recover.bailout=False \
-Dtornado.partial.unroll.factor=32 \
-Dtornado.fpga.conf.file=$PROJECT_ROOT/fpga_config/${FPGA_BOARD}.conf -Xms30g -Xmx30g -Dfile.encoding=UTF-8 -Dsun.stdout.encoding=UTF-8 -Dsun.stderr.encoding=UTF-8"

#  -Dopencl.usedriver.schedule=false -Dtornado.precompiled.binary=./tornadoFilter.xclbin,s0.t0.device=${DEVICE_ID}
run_info () {
  # Display variables and run info
  echo
  echo "Tests will run with the following arguments: " 
  echo "============================"
  echo "DEVICE: $DEVICE"
  echo "SCALE_FACTOR: $SF"
  echo "Epochs: $EPOCHS"
  echo "RUN_CPU: $RUN_CPU"
  echo "JVM_OPTIONS: $JVM_OPTIONS"
  echo "TESTS_RESULTS_DIR: $TESTS_RESULTS_DIR"
  echo "============================"
  echo
}

run_info

#echo "Do you want to continue? (yes|YES|y)"

#read confirm

#case $confirm in
#  "yes"|"YES"|"y")
#    ;;
#  *)
#    exit 0
#    ;;
#esac

setup

tornado --devices


for ((i = 0; i < ${#OPERATORS[@]}; i++))
do
  IFS=' ' read -r -a inputs <<< ${OPERATORS[$i]}

  OPERATOR_OUTPUT_DIR=$TESTS_RESULTS_DIR"/"${inputs[0]}

  mkdir $OPERATOR_OUTPUT_DIR

  for ((epoch = 1; epoch <= $EPOCHS; epoch++))
  do
    echo "Epoch $epoch for operator ${inputs[0]}"
    tornado --printKernel --enableProfiler console --jvm="${JVM_OPTIONS}" --classpath $TORNADO_CLASSPATH  org.fdl.Main $RUN_CPU ${inputs[@]} > $OPERATOR_OUTPUT_DIR/run${epoch}.log
    if [ $DEVICE = "gpu" ]; then
#      mv gpu.metrics $OPERATOR_OUTPUT_DIR/run${epoch}.gpu.metrics
    echo "test"
    fi
  done
done

