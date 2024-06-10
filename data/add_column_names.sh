#!/bin/bash

# Define an associative array with table names as keys and column names as values
declare -A tpch_tables=(
  ["customer"]="custkey|name|address|nationkey|phone|acctbal|mktsegment|comment|"
  ["orders"]="orderkey|custkey|orderstatus|totalprice|orderdate|orderpriority|clerk|shippriority|comment|"
  ["lineitem"]="orderkey|partkey|suppkey|linenumber|quantity|extendedprice|discount|tax|returnflag|linestatus|shipdate|commitdate|receiptdate|shipinstruct|shipmode|comment|"
  ["nation"]="nationkey|name|regionkey|comment|"
  ["region"]="regionkey|name|comment|"
  ["part"]="partkey|name|mfgr|brand|type|size|container|retailprice|comment|"
  ["partsupp"]="partkey|suppkey|availqty|supplycost|comment|"
  ["supplier"]="suppkey|name|address|nationkey|phone|acctbal|comment|"
)

# Iterate over the array and add column names to each file
for table in "${!tpch_tables[@]}"; do
  sed -i "1i ${tpch_tables[$table]}" "${table}.tbl"
done
