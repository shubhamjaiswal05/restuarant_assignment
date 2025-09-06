package com.assignment.service

import com.assignment.constants.ApplicationConstants
import com.assignment.utils.ApplicationUtils
import com.typesafe.config.Config
import org.apache.spark.internal.Logging
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.{DataFrame, SparkSession}

import java.time.{Duration, LocalDateTime}
import java.time.format.DateTimeFormatter
import java.util.Properties

object PipelineService extends Logging {

  def executePipelineService(pipeLineConfig: Config )(implicit sparkSession: SparkSession): Boolean = {


    val pipelineStartTime = LocalDateTime.now()
    logInfo(s"pipelineStartTime : ${pipelineStartTime}")

    val jsonPath: String = pipeLineConfig.getString(ApplicationConstants.SOURCE_JSON_PATH)
    val jsonSchema : StructType = ApplicationConstants.fullSchema
    val jdbcURL: String = pipeLineConfig.getString(ApplicationConstants.JDBC_URL)
    val driver : String = pipeLineConfig.getString(ApplicationConstants.DRIVER)
    val sqlLiteTable : String = pipeLineConfig.getString(ApplicationConstants.SQLLITE_TABLE)
    val checkpointPathForReview = pipeLineConfig.getString(ApplicationConstants.CHECKPOINT_PATH_FOR_REVIEW)

   val lockStatus = lockService.createLockFile(pipeLineConfig.getString(ApplicationConstants.LOCK_FILE_PATH))
   print(s"lockFile : ${lockStatus} and ${pipeLineConfig.getString(ApplicationConstants.LOCK_FILE_PATH)}")

    logInfo(s"Reading JSON FILE FROM PATH : $jsonPath -- Started")

    val jsonReadStartTime = LocalDateTime.now()
    val rawResturantDF  : DataFrame  = ApplicationUtils.readJson(jsonPath,jsonSchema)
    val jsonReadEndTime = LocalDateTime.now()
    logInfo(s"Reading and Flattening JSON file completed with count ${rawResturantDF.count()} and time taken ${Duration.between(jsonReadStartTime, jsonReadEndTime).toMillis} milliseconds ")

    logInfo(s"Reading max timestamp from checkpoint path")
    val checkPointTimestamp = ApplicationUtils.getLastProcessedTimestamp(checkpointPathForReview)
    logInfo(s"Max timestamp from checkpoint path :- ${checkPointTimestamp}")



    logInfo("Reading data from DataBase -- Started")
    val sqliteReadStartTime = LocalDateTime.now()
    val rawReviewDF : DataFrame = ApplicationUtils.readFromDataBase(jdbcURL,sqlLiteTable,driver)
    val sqliteReadEndTime = LocalDateTime.now()
    logInfo(s"Reading data from DataBase completed with count ${rawReviewDF.count()} and time taken ${Duration.between(sqliteReadStartTime, sqliteReadEndTime).toMillis} milliseconds ")


    val ( crctResturantDF, crctRreviewDF ) = ApplicationUtils.normalizeData(rawResturantDF,rawReviewDF,checkPointTimestamp)

    val (finalresturantDF , finalreviewDF) = ApplicationUtils.handleNullData(crctResturantDF,crctRreviewDF)

    finalresturantDF.printSchema()
    finalresturantDF.show(false)
    finalreviewDF.printSchema()
    finalreviewDF.show(false)

    logInfo("Write Data to BQ")
    val dataWriteStartTime = LocalDateTime.now()
    val writeToBQ = ApplicationUtils.WriteToBigQuery(finalresturantDF,finalreviewDF,pipeLineConfig)
    val dataWriteEndTime = LocalDateTime.now()
    logInfo(s"Data Write to BigQuery completed with status $writeToBQ and time taken ${Duration.between(dataWriteStartTime, dataWriteEndTime).toMillis} milliseconds ")

    logInfo(s"update checkpoint after writing to BQ")
    ApplicationUtils.updateLastProcessedTimestamp(checkpointPathForReview,finalreviewDF)
    logInfo(s"updated checkpoint after writing to BQ")


    val pipelineEndTime = LocalDateTime.now()
    logInfo(s"endTime : ${pipelineEndTime}")

    val duration = Duration.between(pipelineStartTime, pipelineEndTime)
    logInfo("Total time taken for the pipeline to execute: " + duration.toMillis + " milliseconds")


    true
  }
}
