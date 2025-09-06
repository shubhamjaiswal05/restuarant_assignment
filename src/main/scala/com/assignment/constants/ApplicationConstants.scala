package com.assignment.constants

import org.apache.spark.sql.types.{StructField, StructType}
import org.apache.spark.sql.types._

object ApplicationConstants {

  val actionName = "app.actionName"
  val SOURCE_JSON_PATH = "app.sourceJsonPath"
  val JDBC_URL = "app.jdbcURL"
  val DRIVER  ="app.driver"
  val SQLLITE_TABLE = "app.sqlTable"
  val CHECKPOINT_PATH_FOR_REVIEW = "app.checkpointPathForReview"

  //BQ related data
  val GCP_PROJECT_ID = "app.gcpProjectId"
  val BQ_DATASET = "app.bqDataset"
  val BQ_RESTURANT_TABLE = "app.bqResturantTable"
  val BQ_REVIEW_TABLE = "app.bqReviewTable"
  val BQ_RESTURANT_WRITE_MODE = "app.bqResturantWriteMode"
  val BQ_REVIEW_WRITE_MODE= "app.bqReviewWriteMode"
  val LOCK_FILE_PATH = "app.lockPath"
  val RUN_TYPE = "app.runType"
  val LOCAL_OUTPUT_PATH = "app.localOutputPath"




  val menuItemType = StructType(Seq(
    StructField("price", StringType, nullable = true),
    StructField("veg_or_non_veg", StringType, nullable = true)
  ))

  val restaurantSchema = StructType(Seq(
    StructField("name", StringType, nullable = true),
    StructField("rating", StringType, nullable = true),
    StructField("rating_count", StringType, nullable = true),
    StructField("cost", StringType, nullable = true),
    StructField("address", StringType, nullable = true),
    StructField("cuisine", StringType, nullable = true),
    StructField("lic_no", StringType, nullable = true),
    StructField("menu", MapType(StringType, MapType(StringType, menuItemType)), nullable = true),
    StructField("link", StringType, nullable = true)
  ))

  val citySchema = StructType(Seq(
    StructField("link", StringType, nullable = true),
    StructField("restaurants", MapType(StringType, restaurantSchema), nullable = true)
  ))

  val fullSchema = StructType(Seq(
    StructField("Abohar", citySchema, nullable = true)
  ))


  val sqlTableColumns = List("id","product_id","user_id","profile_name","helpfulness_numerator",
    "helpfulness_denominator","score","time","summary","text")

  val jsonTableColumns = List("id","name","city","rating","rating_count","current_symbol","cost",
    "cuisine","lic_no","link","address")

  val configMandatoryField = Seq("actionName","sourceJsonPath","driver","sqlTable","jdbcURL")

  val nullMapJson = Map(
    "name" -> "NA",
    "city" -> "NA",
    "rating" -> "NA",
    "rating_count" -> "NA",
    "current_symbol" -> "NA",
    "cost" -> 0.0,
    "cuisine" -> "NA",
    "lic_no" -> "NA",
    "link" -> "NA",
    "address" -> "NA"
  )

  val nullMapSqlite = Map(
      "profile_name" -> "NA",
      "helpfulness_numerator" -> 0,
      "helpfulness_denominator" -> 0,
      "score" -> 0,
      "time" -> "1970-01-01 00:00:00",
      "summary" -> "NA",
      "text" -> "NA"
  )


}