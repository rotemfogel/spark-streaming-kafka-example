package me.rotemfo.spark

import me.rotemfo.config.Config.{KAFKA_SERVERS, KAFKA_TOPIC}
import org.apache.spark.sql.{Dataset, Row, SparkSession}

object SparkStreaming {

  private def processBatch(df: Dataset[Row], batchId: Long): Unit = {
    println(s"=== batch $batchId, rows=${df.count()} ===")
    df.show(numRows = 100, truncate = false)
  }

  def main(args: Array[String]): Unit = {
    SparkSession
      .builder()
      .master("local[*]")
      .appName(getClass.getSimpleName)
      .getOrCreate()
      .readStream.format("kafka")
      .option("kafka.bootstrap.servers", KAFKA_SERVERS)
      .option("subscribe", KAFKA_TOPIC)
      .option("startingOffsets", "earliest")
      .option("failOnDataLoss", "false")
      .option("maxOffsetsPerTrigger", 1000000)
      .option("minPartitions", 128)
      .option("kafka.fetch.min.bytes", "5242880")
      .option("kafka.max.partition.fetch.bytes", "10485760")
      .option("kafka.request.timeout.ms", "300000")
      .option("kafka.default.api.timeout.ms", "300000")
      .load()
      .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
      .writeStream
      .foreachBatch((df: Dataset[Row], batchId: Long) => processBatch(df, batchId))
      .start()
      .awaitTermination()
  }
}
