package acceleration.operators.sort

import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.SortOrder

//object SortOrder {
//  val sortNullsLast = 'id.asc_nullsLast
//}

// GlobalVariable.scala
object SortOrder {
  val sortNullsLast: SortOrder = 'suppkey.asc_nullsLast
  val seq: Seq[SortOrder] = Seq[SortOrder](sortNullsLast)
}

