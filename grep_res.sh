#!/bin/bash

if [ $# -lt 1 ];
then
    echo "need log dir"
    exit -1
fi

EPOCHS=5
if [ $# -lt 2 ];
then
    echo "epoch is default"
else
    EPOCHS=$2
fi
echo "epoch is set to ${EPOCHS}"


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

TESTS_RESULTS_DIR=$1

for ((i = 0; i < ${#OPERATORS[@]}; i++))
do
  IFS=' ' read -r -a inputs <<< ${OPERATORS[$i]}

  OPERATOR_OUTPUT_DIR=$TESTS_RESULTS_DIR"/"${inputs[0]}


  for ((epoch = 1; epoch <= $EPOCHS; epoch++))
  do
    echo "Epoch $epoch for operator ${inputs[0]}"
    cat "${OPERATOR_OUTPUT_DIR}/run${epoch}.log" | grep "TOTAL_KERNEL_TIME"
  done
done

