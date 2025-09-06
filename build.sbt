
version := "0.0.1"
scalaVersion := "2.13.8"

val sparkVersion = "3.5.2"


libraryDependencies ++= Seq(

  "com.typesafe" % "config" % "1.3.3",
  "org.apache.spark" %% "spark-core" % sparkVersion ,
  "org.apache.spark" %% "spark-sql" % sparkVersion ,
  "org.xerial" % "sqlite-jdbc" % "3.42.0.0",
  "com.google.cloud.spark" %% "spark-bigquery-with-dependencies" % "0.36.1",
  "org.scala-lang" % "scala-library" % scalaVersion.value,
  //logging library
  "com.typesafe" % "config" % "1.4.2",
  "org.slf4j" % "slf4j-api" % "1.7.29",
  //Scala Test Modules
  "org.scalatest" %% "scalatest" % "3.1.2" % "test"
).map(_.exclude("org.slf4j", "slf4j-simple"))
  .map(_.exclude("log4j", "log4j"))


initialize := {
  val _ = initialize.value // run the previous initialization
  val required = "17"
  val current  = sys.props("java.specification.version")
  assert(current == required, s"Unsupported JDK: java.specification.version $current != $required")
}

ThisBuild / evictionErrorLevel := Level.Warn

assemblyMergeStrategy in assembly := {
  case PathList("META-INF", xs @ _*) => MergeStrategy.discard
  case "log4j.properties"            => MergeStrategy.last
  case x                             => MergeStrategy.first
}

//initializing buildinfo to know what version of code is running

//This is the entry point for the application
// sbt assembly
assemblyMergeStrategy in assembly := {
  case PathList("META-INF", xs@_*) => MergeStrategy.discard
  case "log4j.properties" => MergeStrategy.last
  case x => MergeStrategy.first
}

assemblyJarName in assembly := s"${name.value.toLowerCase()}_2.13-${version.value}.jar"


ThisBuild / scapegoatVersion := "1.4.12"
scapegoatReports := Seq("all")
// to ignore errors due to Traversable methods like max, reduce
// enabling this rule forces to use Option. Eg: reduceOption instead of reduce
scapegoatDisabledInspections := Seq("UnsafeTraversableMethods")

