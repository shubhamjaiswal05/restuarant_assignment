package com.assignment.test.utils

import com.assignment.DataPipelineMain
import com.assignment.constants.ApplicationConstants
import com.assignment.service.PipelineService
import com.assignment.test.Helpers
import com.assignment.utils.ApplicationUtils
import com.typesafe.config.{Config, ConfigFactory}
import org.apache.spark.sql.functions._
import org.scalatest.flatspec.AnyFlatSpec


import java.io.File
import java.nio.file.Files
import scala.util.{Failure, Success, Try}

class TestDataPipeLineKickStarter extends AnyFlatSpec with Helpers{

  "Pipeline KickStarter" should "run successfully for project" in {

    print(pipeLineConfig)
    val jsonpath = pipeLineConfig.getString(ApplicationConstants.SOURCE_JSON_PATH)

    val args: Array[String] = Array(jsonpath,"load_d")

    val output = Try {PipelineService.executePipelineService(pipeLineConfig)}
    val whatWeThink = output match {
      case Success(e) => Success
      case _          => Failure
    }
    assertResult(Success)(whatWeThink)

  }




}