package com.assignment.service

import com.assignment.constants.ApplicationConstants
import com.assignment.utils.ApplicationUtils
import com.typesafe.config.Config
import org.apache.spark.internal.Logging
import org.apache.spark.sql.types.StructType
import com.assignment.exception._
import com.assignment.utils.ApplicationUtils.logError
import org.apache.spark.sql.{DataFrame, SparkSession}

import java.io.{File, PrintWriter}

object lockService extends Logging {


  /** Check if the lock file exists */
  def isLockPresent(path: String): Boolean = {
    val file = new File(path)
    file.exists() && file.isDirectory
  }

  /** Create the lock file (returns true if created successfully) */
  def createLockFile(path: String): Boolean = {

    logInfo("check if lock file present or not ")
    val lockFileCheck = isLockPresent(path)
    logInfo(s"lock file present or not : ${lockFileCheck}")

    if(lockFileCheck){
      logError(s" Lock file already exists at path: $path ")
      throw new LockFileAlreadyExistsException(s"Lock file already exists at path: $path")
    }

    val file = new File(path)
    if (!file.exists()) {
     try {
        val writer = new PrintWriter(file)
        writer.write(s"LOCKED at ${java.time.LocalDateTime.now()}")
        writer.close()
        return true
      }
     catch {
        case e: Exception =>
          logError(s"Failed to create lock file: ${e.getMessage}")
          throw new pathNotFoundException(s"path not exists $path: ${e.getMessage}")

          false
      }
    }
    else {
      false
    }

  }

  /** Delete the lock file */
  def deleteLockFile(path: String): Boolean = {
    val file = new File(path)

    if (file.exists()) {
      logInfo(s"deleted file ${file}")
      file.delete()


    } else {
      true
    }
  }

}
