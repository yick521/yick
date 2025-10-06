package com.zhugeio.etl.dwkudu

import com.zhugeio.etl.dwkudu.dao.FrontDao
import com.zhugeio.etl.dwkudu.service.MainService
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.spark.SparkConf
import org.apache.spark.streaming.kafka010.LocationStrategies.PreferConsistent
import org.apache.spark.streaming.kafka010.{CanCommitOffsets, ConsumerStrategies, HasOffsetRanges, KafkaUtils}
import org.apache.spark.streaming.{Seconds, StreamingContext}

import scala.collection.mutable.ListBuffer

object DwKuduApp {


  def main(args: Array[String]) {
    val status = FrontDao.getBatchStatus()
    val dbtype = Config.getInt(Config.DBTYPE, 1)
    if (dbtype == 1) {
      if (status.isEmpty || status.get != 2) {
        println("Today's kudu-exchange doesn't finish,etl-dw-kudu is exiting.")
        System.exit(0)
      } else if (status.get == 2) {
        println("Today's kudu-exchange has finish,etl-dw-kudu is starting.")
      }
    }
    System.setProperty("spark.streaming.stopGracefullyOnShutdown", "true")
    val Array(brokers, topics, groupId) = Array(Config.getProp(Config.KAFKA_BROKERS), Config.getProp(Config.KAFKA_SOURCE_TOPIC), Config.getProp(Config.KAFKA_GROUP_ID))

    val sparkConf = new SparkConf()
      .setAppName("DwKuduApp")
    //      .setMaster("local[3]")
    var seconds = 10L;
    if (args.size == 1) {
      seconds = args(0).toLong
    }
    val ssc = new StreamingContext(sparkConf, Seconds(seconds))

    val topicsSet = topics.split(",").toSet
    val kafkaParams = Map[String, Object](
      "bootstrap.servers" -> brokers,
      "key.deserializer" -> classOf[StringDeserializer],
      "value.deserializer" -> classOf[StringDeserializer],
      "key.serializer" -> "org.apache.kafka.common.serialization.StringSerializer",
      "value.serializer" -> "org.apache.kafka.common.serialization.StringSerializer",
      "auto.offset.reset" -> "earliest",
      "group.id" -> groupId,
      "enable.auto.commit" -> (false: java.lang.Boolean),
      "fetch.message.max.bytes" -> "10000121")

    val messages = KafkaUtils.createDirectStream[String, String](ssc, PreferConsistent, ConsumerStrategies.Subscribe[String, String](topicsSet, kafkaParams))
    messages.foreachRDD { rdd =>
      println("begin offset :" + rdd.asInstanceOf[HasOffsetRanges].offsetRanges.mkString(","))
      val result = rdd.foreachPartition {
        partitionOfRecords => {
          val msgs = new ListBuffer[ZGMessage]()
          partitionOfRecords.foreach(msg => {
            msgs += new ZGMessage(msg.topic(), msg.partition(), msg.offset(), msg.key(), msg.value())
          })
          if (msgs.nonEmpty) {
            MainService.process(msgs)
          }
        }
      }
      //save offset
      println(result)
      val offsetRanges = rdd.asInstanceOf[HasOffsetRanges].offsetRanges
      messages.asInstanceOf[CanCommitOffsets].commitAsync(offsetRanges)
    }
    ssc.start()
    ssc.awaitTermination()
  }

}