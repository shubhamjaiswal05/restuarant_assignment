package com.assignment

import com.assignment.constants.ApplicationConstants
import com.assignment.exception._
import com.assignment.service.{PipelineService, lockService}
import com.assignment.utils.ApplicationUtils
import com.typesafe.config.{Config, ConfigFactory}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession

import java.io.File
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter


object DataPipelineMain extends Logging {

  def main(args: Array[String]): Unit = {

    //val args=Array("")
    val DATEFORMATTER: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH-mm-ss")

    val JOB_START_TIME: String = LocalDateTime.now().format(DATEFORMATTER)
    val startTimeMillis = System.currentTimeMillis()

    logInfo(s"Check if there is any argument passed or not ")
    if (args.isEmpty) {
      println("Please provide the path to the config file as the first argument.")
      sys.exit(1)
    }

    val configPath = args(0)
    val pipeLineConfig: Config = ConfigFactory.parseFile(new File(configPath)).resolve()
    val actionName = pipeLineConfig.getString(ApplicationConstants.actionName)

    logInfo("Creating SparkSession for the flow ")
    implicit val spark: SparkSession = ApplicationUtils.createSparkSession(actionName)


    try {

      logInfo("check lock path")
      val lockStatus = lockService.createLockFile(ApplicationConstants.LOCK_FILE_PATH)

      logInfo("validate Config file ")
      val configValidationStatus = ApplicationUtils.validateConfig(pipeLineConfig, ApplicationConstants.configMandatoryField)
      logInfo(s" Config file validated with status ${configValidationStatus}")


      logInfo("Starting the Pipeline Service")
      PipelineService.executePipelineService(pipeLineConfig)


    }
    catch {
      case e: IllegalArgumentException =>
        logError("Exception in triggering application.. app exiting", e)
        throw e

      case e: TableNotFoundException =>
        logError("Exception in triggering application.. app exiting", e)
        throw e

      case e: LockFileAlreadyExistsException =>
        logError("Exception in triggering application.. app exiting", e)
        throw e

      case e: pathNotFoundException =>
        logError("Exception in triggering application.. app exiting", e)
        throw e

      case e: ConfigException =>
        logError("Exception in configurations.. app exiting", e)
        throw e

      case e: Exception =>
        logError("Exception in processing .. app exiting", e)
        throw e

    } finally {

      val deleteLockStatus = lockService.
        deleteLockFile(pipeLineConfig.getString(ApplicationConstants.LOCK_FILE_PATH) )
      logInfo(s"Lock file deleted with status : ${deleteLockStatus}")

      val endTimeMillis = System.currentTimeMillis()
      val totalTimeSeconds = (endTimeMillis - startTimeMillis) / 1000
      logInfo(s"Job started at: $JOB_START_TIME")
      logInfo(s"Job ended at: ${LocalDateTime.now().format(DATEFORMATTER)}")
      logInfo(s"Total time taken: $totalTimeSeconds seconds")
      logInfo("Releasing Spark Session")
      spark.stop()
    }


  }
}
