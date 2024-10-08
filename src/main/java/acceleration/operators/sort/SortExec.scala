package acceleration.operators.sort

/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */


import java.util.concurrent.TimeUnit._
import org.apache.spark.{SparkConf, SparkEnv, TaskContext}
import org.apache.spark.executor.TaskMetrics
import org.apache.spark.memory.{TaskMemoryManager, UnifiedMemoryManager}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen.{CodeGenerator, CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.plans.physical._
import org.apache.spark.sql.catalyst.util.DateTimeConstants.NANOS_PER_MILLIS
import org.apache.spark.sql.execution.{BlockingOperatorWithCodegen, CodegenSupport, SortPrefixUtils, SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.metric.SQLMetrics
import org.apache.spark.sql.types.{DataType, StructField, StructType}
import org.apache.spark.util.collection.unsafe.sort.PrefixComparators
import org.apache.spark.memory.UnifiedMemoryManager

import scala.collection.mutable.ListBuffer

/**
 * Performs (external) sorting.
 *
 * @param global when true performs a global sort of all partitions by shuffling the data first
 *               if necessary.
 * @param testSpillFrequency Method for configuring periodic spilling in unit tests. If set, will
 *                           spill every `frequency` records.
 */
case class SortExec(
                     sortOrder: Seq[SortOrder],
                     global: Boolean,
                     schema: StructType)
  {

//  def output: Seq[Attribute] = child.output

  def outputOrdering: Seq[SortOrder] = sortOrder

  def requiredChildDistribution: Seq[Distribution] =
    if (global) OrderedDistribution(sortOrder) :: Nil else UnspecifiedDistribution :: Nil

  private val enableRadixSort = true

  var rowSorter: UnsafeExternalRowSorter = _

  /**
   * This method gets invoked only once for each SortExec instance to initialize an
   * UnsafeExternalRowSorter, both `plan.execute` and code generation are using it.
   * In the code generation code path, we need to call this function outside the class so we
   * should make it public.
   */
  def createSorter(): UnsafeExternalRowSorter = {
//    val ordering = RowOrdering.create(sortOrder, output)


    // The comparator for comparing prefix
//    val boundSortExpression = BindReferences.bindReference(sortOrder.head, output)
//    val prefixComparator = SortPrefixUtils.getPrefixComparator(sortOrder.head)
    val prefixComparator = PrefixComparators.LONG

    val canUseRadixSort = enableRadixSort && sortOrder.length == 1
//    &&
//      SortPrefixUtils.canSortFullyWithPrefix(boundSortExpression)

    // The generator for prefix
    val array = new Array[DataType](1)
    array(0) = schema.fields(1).dataType
//    println(array)
//    val prefixExpr = SortPrefix(array)
    val prefixProjection = UnsafeProjection.create(schema)


    val prefixComputer = new UnsafeExternalRowSorter.PrefixComputer {
      private val result = new UnsafeExternalRowSorter.PrefixComputer.Prefix
      override def computePrefix(row: InternalRow):
      UnsafeExternalRowSorter.PrefixComputer.Prefix = {
        val prefix = prefixProjection.apply(row)
        result.isNull = prefix.isNullAt(0)
        // Change this line to sort based on the column
        result.value =  prefix.getLong(1)
        result
      }
    }

    val pageSize = 1L * 1024 * 1024 * 64L //64MB


    val mySequence = ListBuffer[DataType]()
    for (i <- 1 to schema.fields.length) {
      mySequence += schema.fields(i-1).dataType
    }

    val ordering = InterpretedOrdering.forSchema(mySequence)
//    println(ordering)

    val taskMemoryManager = new TaskMemoryManager(
       UnifiedMemoryManager(
        new SparkConf().set("spark.memory.offHeap.enabled", "false"),
        Runtime.getRuntime().availableProcessors()
      ),
      0
    );


    rowSorter = UnsafeExternalRowSorter.create(
      schema, ordering, prefixComparator, prefixComputer, pageSize, canUseRadixSort, taskMemoryManager)

    rowSorter
  }

//  protected override def doExecute(): RDD[InternalRow] = {
//
//    child.execute().mapPartitionsInternal { iter =>
//      val sorter = createSorter()
//
//      val metrics = TaskContext.get().taskMetrics()
//       Remember spill data size of this task before execute this operator so that we can
//       figure out how many bytes we spilled for this operator.
//      val sortedIterator = sorter.sort(iter.asInstanceOf[Iterator[UnsafeRow]])
//
//      sortedIterator
//    }
//  }

  def usedInputs: AttributeSet = AttributeSet(Seq.empty)

//  def inputRDDs(): Seq[RDD[InternalRow]] = {
//    child.asInstanceOf[CodegenSupport].inputRDDs()
//  }

  // Name of sorter variable used in codegen.
  private var sorterVariable: String = _

  /**
   * In SortExec, we overwrites cleanupResources to close UnsafeExternalRowSorter.
   */
  def cleanupResources(): Unit = {
    if (rowSorter != null) {
      // There's possible for rowSorter is null here, for example, in the scenario of empty
      // iterator in the current task, the downstream physical node(like SortMergeJoinExec) will
      // trigger cleanupResources before rowSorter initialized in createSorter.
      rowSorter.cleanupResources()
    }
  }

//  protected def withNewChildInternal(newChild: SparkPlan): SortExec =
//    copy(child = newChild)
}

