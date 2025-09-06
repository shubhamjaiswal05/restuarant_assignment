package com.assignment.test

import com.typesafe.config.{Config, ConfigFactory}
import org.apache.spark.sql.SparkSession

import java.io.File

trait Helpers {
  implicit val spark: SparkSession = {
    SparkSession
      .builder()
      .master("local")
      .appName("datapipeline-starter-test-suite")
      .config("spark.io.compression.codec", "snappy")
      .config("spark.driver.maxResultSize","2g")
      .getOrCreate()
  }

  val localConfigPath: String = "src/test/resources/application.conf"

  val pipeLineConfig: Config = ConfigFactory.parseFile(new File(localConfigPath)).resolve()

}
