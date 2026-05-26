package me.rotemfo.kafka

import me.rotemfo.config.Config.{KAFKA_SERVERS, KAFKA_TOPIC}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord, RecordMetadata}
import org.apache.kafka.common.serialization.StringSerializer

import java.util.Properties
import java.time.{Instant, ZoneId}
import java.time.format.DateTimeFormatter

import scala.util.{Failure, Success, Try}

object Producer {

  private val IntervalMillis   = 500L

  def main(args: Array[String]): Unit = {
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA_SERVERS)
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.CLIENT_ID_CONFIG, "scala-playground-producer")
    props.put(ProducerConfig.ACKS_CONFIG, "all")

    val producer = new KafkaProducer[String, String](props)

    sys.addShutdownHook {
      println("Shutting down producer...")
      producer.flush()
      producer.close()
    }

    val formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")
      .withZone(ZoneId.systemDefault())

    println(s"Producing to topic '$KAFKA_TOPIC' on $KAFKA_SERVERS every ${IntervalMillis}ms. Press Ctrl+C to stop.")
    while (true) {
      val key    = s"key-a"
      val ts     = formatter.format(Instant.ofEpochMilli(System.currentTimeMillis()))
      val value  = s"message at $ts"
      val record = new ProducerRecord[String, String](KAFKA_TOPIC, key, value)

      producer.send(record, (metadata: RecordMetadata, exception: Exception) => {
        Option(exception) match {
          case Some(e) => System.err.println(s"Failed to send record key=$key: ${e.getMessage}")
          case None    =>
            println(s"Sent key=$key partition=${metadata.partition()} offset=${metadata.offset()}")
        }
      })

      Try(Thread.sleep(IntervalMillis)) match {
        case Failure(_: InterruptedException) =>
          Thread.currentThread().interrupt()
          return
        case Failure(e) => throw e
        case Success(_) => ()
      }
    }
  }
}
