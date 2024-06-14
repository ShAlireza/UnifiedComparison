#!/bin/bash

set -xe

POSSIBLE_DEVICES=("cpu" "gpu" "fpga")
SPARK_DOWNLOAD_URL="https://dlcdn.apache.org/spark/spark-3.5.1/spark-3.5.1-bin-hadoop3.tgz"
SPARK_FOLDER_NAME="spark-3.5.1-bin-hadoop3"
TPCH_DBGEN_REPO="https://github.com/electrum/tpch-dbgen.git"
TPCH_DBGEN_FOLDER="tpch-dbgen"
TORNADOVM_REPO="https://github.com/ShAlireza/TornadoVM"
TORNADOVM_FOLDER="TornadoVM"
DEVICE="cpu"
SF=1

usage () {
   # Display Help
   echo "Setups TornadoVM and runs all tests for given device."
   echo
   echo "Syntax: run_tests.sh -d DEVICE -s SCALE_FACTOR [-h]"
   echo "options:"
   echo "d     Target device"
   echo "s     Scale factor for TPCH tables"
   echo "h     Print this Help."
   echo
}

run_info () {
  # Display variables and run info
  echo
  echo "Tests will run with the following arguments: " 
  echo "============================"
  echo "DEVICE: $DEVICE"
  echo "SCALE_FACTOR: $SF"
  echo "============================"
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
  git clone $TPCH_DBGEN_REPO
  rm -rf $TPCH_DBGEN_REPO/.git
  cd $TPCH_DBGEN_FOLDER
  make
  cd ..
}

setup_tpch_tables () {
  cd $TPCH_DBGEN_FOLDER
  ./dbgen -sf $SF
  cd ..
  mv $TPCH_DBGEN_FOLDER/*.tbl data/
  cd data/
  bash add_column_names.sh
  cd ..
}

setup_tornadovm () {
  git clone $TORNADOVM_REPO
  cd $TORNADOVM_FOLDER
  git checkout develop
  ./bin/tornadovm-installer --jdk jdk21 --backend opencl
  source setvars.sh
  cd ..
}

setup () {
  setup_spark > /dev/null
  setup_tpch_dbgen > /dev/null
  setup_tpch_tables > /dev/null
  setup_tornadovm > /dev/null
}

while getopts "d:s:" opt; do
  case $opt in
    d)
      DEVICE=$OPTARG
      ;;
    s)
      SF=$OPTARG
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


run_info

echo "Do you want to continue? (yes|YES|y)"

read confirm

case $confirm in
  "yes"|"YES"|"y")
    ;;
  *)
    exit 0
    ;;
esac
setup

tornado --devices
