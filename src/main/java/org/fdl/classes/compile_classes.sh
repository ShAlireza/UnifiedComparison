#! /bin/bash
#

JAVA_FILES_DIR=${1:-.}
SPARK_HOME=${2:-/opt/spark}

javac -cp ".:$SPARK_HOME/jars/spark-catalyst_2.12-3.5.0.jar:$SPARK_HOME/jars/spark-sql_2.12-3.5.0.jar:$SPARK_HOME/jars/scala-collection-compat_2.12-2.7.0.jar:$SPARK_HOME/jars/scala-compiler-2.12.18.jar:$SPARK_HOME/jars/scala-library-2.12.18.jar:$SPARK_HOME/jars/scala-reflect-2.12.18.jar:$SPARK_HOME/jars/spark-core_2.12-3.5.0.jar:$SPARK_HOME/jars/spark-unsafe_2.12-3.5.0.jar" $JAVA_FILES_DIR/*.java
