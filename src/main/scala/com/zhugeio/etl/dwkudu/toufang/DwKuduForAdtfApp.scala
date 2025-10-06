package com.zhugeio.etl.dwkudu.toufang

import com.zhugeio.etl.dwkudu.dao.FrontDao
import com.zhugeio.etl.dwkudu.service.MainService
import com.zhugeio.etl.dwkudu.{Config, ZGMessage}
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.spark.SparkConf
import org.apache.spark.streaming.kafka010.LocationStrategies.PreferConsistent
import org.apache.spark.streaming.kafka010.{CanCommitOffsets, ConsumerStrategies, HasOffsetRanges, KafkaUtils}
import org.apache.spark.streaming.{Seconds, StreamingContext}

import scala.collection.mutable.ListBuffer

/**
  * args(0) topic，args(1) groupId
  */
object DwKuduForAdtfApp {
  def main(args: Array[String]) {

    System.setProperty("spark.streaming.stopGracefullyOnShutdown", "true")
    val Array(brokers, topics, groupId) = Array(Config.getProp(Config.KAFKA_BROKERS), Config.getProp("adtf.kafka.sourceTopic"), Config.getProp("adtf.kafka.group.id"))

    val sparkConf = new SparkConf()
      .setAppName("DwKuduForAdtfApp")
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
            AdtfMainService.process(msgs)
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
