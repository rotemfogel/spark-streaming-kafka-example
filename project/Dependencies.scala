import sbt._

object Dependencies {
  lazy val sparkVersion = "4.1.2"
  lazy val sparkSql = "org.apache.spark"       %% "spark-sql"            % sparkVersion
  lazy val sparkStreaming = "org.apache.spark" %% "spark-streaming"      % sparkVersion
  lazy val sparkKafka = "org.apache.spark"     %% "spark-sql-kafka-0-10" % sparkVersion
  lazy val munit = "org.scalameta"             %% "munit"                % "1.3.0"
  lazy val sparkBaseTests = "com.holdenkarau"  %% "spark-testing-base"   % "4.0.1_2.1.3"
  lazy val kafkaClients = "org.apache.kafka"    % "kafka-clients"        % "4.3.0"
}
