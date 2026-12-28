package examples

import org.apache.log4j.{Level, Logger}
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}

object Demo extends App {
  // reduce log output
  Logger.getLogger("org").setLevel(Level.ERROR)

  // SparkSession that is used to create the DataFrames
  val session = SparkSession
    .builder
    .config("spark.master", "local[*]")
    .getOrCreate

  // DataFrame with a filter that checks equality to a String
  val dataFramePosition = session
    .read.option("header", value = true)
    .csv("src/main/resources/data.csv")
    .filter(col("position") === "tester")
  dataFramePosition.show()
  dataFramePosition.explain()

  // math expression is not pushed down, because a cast is required
  val dataFrameAge = session
    .read.option("header", value = true)
    .csv("src/main/resources/data.csv")
    .filter(col("age") <= 25)
  dataFrameAge.show()
  dataFrameAge.explain()

  // schema that defines id column and age column as integers
  val schema = StructType(Array(
    StructField("id", IntegerType, nullable = true),
    StructField("name", StringType, nullable = true),
    StructField("age", IntegerType, nullable = true),
    StructField("position", StringType, nullable = true)))

  // math expression can be pushed down, because we defined the age field as IntegerType
  val dataFrameSchema = session
    .read.option("header", value = true)
    .schema(schema)
    .csv("src/main/resources/data.csv")
    .filter(col("age") <= 25)
  dataFrameSchema.show()
  dataFrameSchema.explain()

  // same operations on the custom base relation
  var dataFrameBaseRelation = session
    .baseRelationToDataFrame(new MyBaseRelation(session))
    .filter(col("position") === "tester")
    .filter(col("age") <= 25)
  dataFrameBaseRelation.show()
  dataFrameBaseRelation.explain()

  // projection pushdown: only name and age are requested from the relation
  val dataFrameProjection = session
    .baseRelationToDataFrame(new MyBaseRelation(session))
    .select("name", "age")
    .filter(col("age") >= 30)
  dataFrameProjection.show()
  dataFrameProjection.explain()

  // nested predicate pushdown: AND, OR, and NOT are evaluated by the source
  val dataFrameNestedPredicate = session
    .baseRelationToDataFrame(new MyBaseRelation(session))
    .filter(
      (col("age") >= 30 && col("position").isin("tester", "developer")) ||
        (col("name").isNotNull && !col("position").equalTo("db engineer"))
    )
  dataFrameNestedPredicate.show()
  dataFrameNestedPredicate.explain()

  // join pushdown: filters on the joined columns can be passed to MyBaseRelation
  val teams = session.createDataFrame(
    session.sparkContext.parallelize(Seq(
      Row(0, "platform"),
      Row(1, "quality"),
      Row(2, "platform"),
      Row(3, "platform"),
      Row(4, "quality"),
      Row(5, "platform"),
      Row(6, "quality"),
      Row(7, "platform"),
      Row(8, "platform"),
      Row(9, "platform")
    )),
    StructType(Array(
      StructField("teamId", IntegerType, nullable = false),
      StructField("team", StringType, nullable = false)))
  )

  val dataFrameJoin = session
    .baseRelationToDataFrame(new MyBaseRelation(session))
    .join(teams, col("id") === col("teamId"), "inner")
    .filter(col("age") <= 25 && col("team") === "platform")
    .select("name", "age", "position", "team")
  dataFrameJoin.show()
  dataFrameJoin.explain()

  // aggregation: push the input filter before aggregation, but keep the count filter after it
  val dataFrameAggregation = session
    .baseRelationToDataFrame(new MyBaseRelation(session))
    .filter(col("age").isNotNull)
    .groupBy("position")
    .count()
    .filter(col("count") >= 2)
  dataFrameAggregation.show()
  dataFrameAggregation.explain()

}
