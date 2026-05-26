import Dependencies._

ThisBuild / scalaVersion := "2.13.18"
ThisBuild / version := "0.1.0-SNAPSHOT"
ThisBuild / organization := "me.rotemfo"
ThisBuild / organizationName := "rotemfo"

lazy val root = (project in file("."))
  .settings(
    name := "spark-streaming-kafka",
    libraryDependencies ++= Seq(
      sparkSql,
      sparkStreaming,
      sparkKafka,
      kafkaClients,
    ),
  )
