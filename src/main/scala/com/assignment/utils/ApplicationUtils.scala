package com.assignment.utils

import com.assignment.constants.ApplicationConstants
import com.assignment.constants.ApplicationConstants._
import com.assignment.exception._
import com.twitter.chill.Input
import com.typesafe.config.{Config, ConfigFactory}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StructType

import java.io.{File, PrintWriter}
import java.sql.Timestamp
import java.time.LocalDateTime
import java.io.File


object ApplicationUtils extends Logging {


  /**
   * Validate Configuration of mandatory parameters
   *
   * @param config       : Application args PipeLine Config.
   * @param requiredKeys : Key Which should be there in config
   * @return : Return its validation staus
   */
  def validateConfig(config: Config, requiredKeys: Seq[String]): Boolean = {
    val missingKeys = requiredKeys.filterNot(key => config.hasPath(key))
    if (missingKeys.nonEmpty) {
      throw new ConfigException(s"Missing required config keys: ${missingKeys.mkString(", ")}")
    }
    true
  }


  /**
   * Create spark Session. Based on the need configure more spark related configurations in application.conf
   * read them and apply them while creating the session
   *
   * @param AppName : Application Name
   * @return valid SparkSession
   */
  def createSparkSession(AppName: String)
  : SparkSession = {

    logInfo(s"Creating sparkSession for $AppName")

    val sparkSession: SparkSession = SparkSession
      .getActiveSession
      .getOrElse(SparkSession.builder
        .appName(s"Process for $AppName")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.files.maxPartitionBytes", 314572800)
        .config("spark.sql.orc.impl", "native")
        .config("spark.sql.orc.enableVectorizedReader", "true")
        .config("hive.support.concurrency", true)
        .config("spark.sql.orcFilterPushDown", true)

        .getOrCreate())
    logInfo("created sparkSession")
    sparkSession
  }

  /**
   * Create mwthod to read data from sqlite db
   *
   * @param jdbcURL :  jdbcURL of database
   * @param table   :  table name to read
   * @param driver  :  driver name
   * @return dataframe after reading sqlite db table without any duplicate
   */
  def readFromDataBase(jdbcURL: String, table: String, driver: String )(implicit spark: SparkSession): DataFrame = {

    val sqliteDF = spark.read.format("jdbc").option("url", jdbcURL).option("dbtable", table).option("driver", driver)
      .load()

    sqliteDF.printSchema()
      //.filter(col("Time").gt(checkPointValue))

    sqliteDF.printSchema()
    if (sqliteDF.count() == 0) {
      logError(s"Table not found or table $table is empty in database")
      throw new TableNotFoundException("Null values found in key columns")
    }


    sqliteDF
  }


  /**
   * Create method to read json file and flatten it
   *
   * @param path   :  path of json file
   * @param schema :  json schema
   * @return flattend dataframe without any duplicate
   */
  def readJson(path: String, schema: StructType)(implicit spark: SparkSession): DataFrame = {

    logInfo("Read nested json dataset")
    val readDf = spark.read.option("multiline", true).schema(schema).json(path)

    readDf.printSchema()

    logInfo("flattening nested json")
    val flattenDF = flattenDataset(readDf)

    flattenDF
  }


  /**
   * Create method to flattening the nested json
   *
   * @param inputDF : nested dataframe
   * @return flattend dataframe without any duplicate
   */
  def flattenDataset(inputDF: DataFrame): DataFrame = {

    val flattenDF = inputDF
      .withColumn("explode_resturant", explode(map_entries(col("Abohar.restaurants"))))
      .withColumn("city_link", col("Abohar.link"))
      .withColumn("city", split(col("city_link"), "/city/")(1))
      .withColumn("id", col("explode_resturant.key"))
      .withColumn("name", col("explode_resturant.value.name"))
      .withColumn("rating", col("explode_resturant.value.rating"))
      .withColumn("rating_count", col("explode_resturant.value.rating_count"))
      .withColumn("cost", col("explode_resturant.value.cost"))
      .withColumn("cuisine", col("explode_resturant.value.cuisine"))
      .withColumn("lic_no", col("explode_resturant.value.lic_no"))
      .withColumn("link", col("explode_resturant.value.link"))
      .withColumn("address", col("explode_resturant.value.address")).
      select(
        "id",
        "name",
        "city",
        "rating",
        "rating_count",
        "cost",
        "cuisine",
        "lic_no",
        "link",
        "address"
      ).distinct()

    val flattenCountF = flattenDF.count()

    logInfo(s"count of flatten data ${flattenCountF}")
    println(s"flattenCountF ${flattenCountF}")

    flattenDF.printSchema()

    flattenDF
  }


  /**
   * Create method to cast and deduplicate the dataset
   *
   * @param jsonDF : resturant dataframe
   * @param sqliteDF : review dataframe
   * @return flattend dataframe without any duplicate
   */
  def normalizeData(resturantDF: DataFrame, reviewDF: DataFrame , checkPointValue : Timestamp)(implicit spark: SparkSession): (DataFrame, DataFrame) = {

    val convertJSonDF = resturantDF.withColumn("cost_split", split(col("cost"), " "))
      .withColumn("current_symbol", trim(col("cost_split")(0)))
      .withColumn("cost", col("cost_split")(1).cast("double"))
      .withColumn("rating", trim(col("rating")))
      .withColumn("rating_count", trim(col("rating_count")))
      .withColumn("lic_no", trim(col("lic_no")).cast("String"))
      .withColumn("name", trim(col("name")))
      .withColumn("city", trim(col("city")))
      .withColumn("cuisine", trim(col("cuisine")))
      .withColumn("link", trim(col("link")))
      .withColumn("address", trim(col("address")))
      .drop(col("cost_split"))
      .dropDuplicates("id", "name")


    val convertSqliteDF = reviewDF
      .withColumn("id", trim(col("Id")))
      .withColumn("user_id", trim(col("UserId")))
      .withColumn("time", from_unixtime(col("Time"), "yyyy-MM-dd HH:mm:ss").cast("timestamp"))
      .withColumn("product_id", trim(col("ProductId")))
      .withColumn("profile_name", trim(col("ProfileName")))
      .withColumn("helpfulness_numerator", trim(col("HelpfulnessNumerator")).cast("int"))
      .withColumn("helpfulness_denominator", trim(col("HelpfulnessDenominator")).cast("int"))
      .withColumn("score", trim(col("Score")).cast("int"))
      .withColumn("summary", trim(col("Summary")))
      .withColumn("text", trim(col("Text")))
      .dropDuplicates("id", "user_id")
      .filter(col("time").gt(checkPointValue))


    (convertJSonDF, convertSqliteDF)

  }

  /**
   * Create method to handleNull
   *
   * @param jsonDF : resturant dataframe
   * @param sqliteDF : review dataframe
   * @return flattend dataframe without any duplicate
   */
  def handleNullData(crctResturantDF: DataFrame, crctReviewDF: DataFrame): (DataFrame, DataFrame) = {

    logInfo("checking null values in key columns")
    val jsonNullKeyCount = crctResturantDF.filter(col("id").isNull).count()
    val sqliteNullKeyCount = crctReviewDF.filter(col("id").isNull or
      col("product_id").isNull or
      col("user_id").isNull).count()

    if (jsonNullKeyCount > 0 || sqliteNullKeyCount > 0) {
      logError(s"Null values found in key columns jsonNullKeyCount : $jsonNullKeyCount , sqliteNullKeyCount : $sqliteNullKeyCount")
      throw new IllegalArgumentException("Null values found in key columns")
    }

    logInfo("populate null with default value")
    val finalJsonDF = crctResturantDF.na.fill(nullMapJson)
      .select(ApplicationConstants.jsonTableColumns.map(col): _*)

    val finalSqliteDF = crctReviewDF.na.fill(nullMapSqlite)
      .select(ApplicationConstants.sqlTableColumns.map(col): _*)

    (finalJsonDF, finalSqliteDF)
  }


  /**
   * Create method to write Dataframe to BQ
   * @param jsonDF : resturant dataframe
   * @param sqliteDF : review dataframe
   * @return flattend dataframe without any duplicate
   */
  def WriteToBigQuery(resturantDF: DataFrame, reviewDF: DataFrame, pipeLineConfig: Config)
                     (implicit spark: SparkSession): Boolean = {


    val runType = pipeLineConfig.getString(ApplicationConstants.RUN_TYPE)
    val dataset = pipeLineConfig.getString(ApplicationConstants.BQ_DATASET)
    val resturantTable = pipeLineConfig.getString(ApplicationConstants.BQ_RESTURANT_TABLE)
    val reviewTable = pipeLineConfig.getString(ApplicationConstants.BQ_REVIEW_TABLE)
    val gcpProjectID = pipeLineConfig.getString(ApplicationConstants.GCP_PROJECT_ID)
    val resturantWriteMode = pipeLineConfig.getString(ApplicationConstants.BQ_RESTURANT_WRITE_MODE)

    val reviewWriteMode = pipeLineConfig.getString(ApplicationConstants.BQ_REVIEW_WRITE_MODE)

    if (runType == "local"){
      logInfo("runType is local and Write data to local path")
      // Write DataFrame to local path in parquet format
      val outputPath = pipeLineConfig.getString(ApplicationConstants.LOCAL_OUTPUT_PATH)

      logInfo(s"Write data to local path ${outputPath}")
      resturantDF.write.mode(SaveMode.Overwrite).option("compression", "snappy").partitionBy("city").parquet(outputPath + "/resturant/")
      reviewDF.orderBy("time").coalesce(1).write.mode(SaveMode.Append).option("compression", "snappy").parquet(outputPath + "/review/")
      logInfo(s"Write data to local completed ")
    }
    else if (runType == "Prod" || runType == "Dev"){

      logInfo(s"runType is ${runType} and Write data to BQ")
      // Write DataFrame to BigQuery

      logInfo("Write data to resturant table in BQ")
      resturantDF.write
        .format("bigquery")
        .option("table", s"$gcpProjectID:$dataset.$resturantTable")
        .option("writeMethod", "direct") // or "indirect"
        .mode(resturantWriteMode) //  "overwrite"
        .save()
      logInfo("Writing data to resturant table in BQ completed")

      if( reviewDF.count() == 0){
        logInfo("No new data to write to Review table in BQ")
        return true
      }

      logInfo("Write data to Review table in BQ")
      reviewDF.write
        .format("bigquery")
        .option("table", s"$gcpProjectID:$dataset.$reviewTable")
        .option("writeMethod", "direct") // or "indirect"
        .mode(reviewWriteMode) // append
        .save()
      logInfo("Write data to Review table in BQ completed")

    }
    else
    {
      logError("Invalid run type, should be either 'local' or 'Prod'")
      throw new IllegalArgumentException("Invalid run type, should be either 'local' or 'Prod'")
      return false
    }

    true

  }


  /**
   * Create method to update checkpoint file with latest max time
   * @param checkpointFilePath : path to update timestamp
   * @param inputDf : review dataframe
   * @return flattend dataframe without any duplicate
   */
  def updateLastProcessedTimestamp(checkpointFilePath : String ,inputDf: DataFrame): Unit = {
    // Get max time from data, if no data set to epoch start
    val maxTimestampOpt = inputDf.agg(max("time")).collect().head.get(0) match {
      case null => None
      case ts: Timestamp => Some(ts)
      case _ => None
    }

    maxTimestampOpt match {
      case Some(maxTs) =>
        val pw = new PrintWriter(new File(checkpointFilePath))
        pw.write(maxTs.toString)
        pw.close()
        println(s"Updated last processed timestamp checkpoint to $maxTs")
      case None =>
        println("No new timestamp to update checkpoint.")
    }


  }



  /**
   * Create method to update checkpoint file with latest max time
   * @param checkpointFilePath : path to update timestamp
   * @return Timestamp to read latest data
   */
  def getLastProcessedTimestamp(checkpointFilePath : String): Timestamp = {
    val file = new File(checkpointFilePath)
    if (!file.exists()) {
      // If no checkpoint file, return epoch start
      Timestamp.valueOf("1970-01-01 00:00:00")
    } else {
      val source = scala.io.Source.fromFile(file)
      val line = try source.getLines().next() finally source.close()
      Timestamp.valueOf(line)
    }
  }




}