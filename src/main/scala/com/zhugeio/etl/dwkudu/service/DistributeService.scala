package com.zhugeio.etl.dwkudu.service

import com.alibaba.fastjson.JSONObject

import java.util.concurrent.Future
import java.util.{HashMap, Random}
import com.zhugeio.etl.dwkudu.Config
import org.apache.commons.lang3.StringUtils
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord, RecordMetadata}
import org.apache.log4j.Logger

import scala.collection.mutable


/**
  * Created by ziwudeng on 9/18/16.
  */
object DistributeService {
  val logger = Logger.getLogger(this.getClass);
  val props = new HashMap[String, Object]()
  props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
    "org.apache.kafka.common.serialization.StringSerializer")
  props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
    "org.apache.kafka.common.serialization.StringSerializer")
  props.put(ProducerConfig.ACKS_CONFIG, "0")
  props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy")
  props.put(ProducerConfig.LINGER_MS_CONFIG, "100")
  props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Config.getProp(Config.KAFKA_BROKERS))


  val saslUserName = Config.getProp(Config.KAFKA_SASL_USERNAME)
  val saslPassWord = Config.getProp(Config.KAFKA_SASL_PASSWORD)
  if (StringUtils.isNotEmpty(saslUserName) && StringUtils.isNotEmpty(saslPassWord)) {
    //sasl认证
    props.put("ssl.endpoint.identification.algorithm", "https")
    props.put("security.protocol", "SASL_SSL")
    props.put("sasl.mechanism", "PLAIN")
    var prefix = "org.apache.kafka.common.security.plain.PlainLoginModule"
    props.put("sasl.jaas.config", String.format("%s required username=\"%s\" password=\"%s\";", prefix, saslUserName, saslPassWord));

  }


  if (Config.getProp(Config.KAFKA_BUFFER_MEMORY) != null) {
    props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, Config.getProp(Config.KAFKA_BUFFER_MEMORY).trim)
  }

  val producerMap = new mutable.HashMap[Integer, KafkaProducer[String, String]]()

  var producerSingles = 1;
  if (Config.getProp(Config.KAFKA_PRODUCER_NUMBER) != null) {
    producerSingles = Config.getInt(Config.KAFKA_PRODUCER_NUMBER);
  }

  println("kafka生产者配置：" + props.toString)
  for (i <- 0 until producerSingles) {
    producerMap.put(i, new KafkaProducer[String, String](props))
  }

  val random = new Random()


  def distribute(json: com.alibaba.fastjson.JSONObject): Unit = {
    simpleSend(new ProducerRecord[String, String](Config.getProp(Config.KAFKA_SEND_TOPIC), json.getString("app_id"), json.toJSONString))
  }

  def simpleSend(record: ProducerRecord[String, String]): Unit = {
    if (producerSingles == 1) {
      producerMap(0).send(record);
    } else {
      val mod = random.nextInt(producerSingles);
      producerMap(mod).send(record);
    }
  }

  //发生异常消息到 topic中
  def distributeErrorMsg(json: JSONObject): Unit = {
    val appId: String = json.getJSONObject("data").get("app_id").toString
    simpleSend(new ProducerRecord[String, String](Config.getProp(Config.KAFKA_SEND_DATA_QUALITY_TOPIC), appId, json.toJSONString))
  }

  def sendCount(jsonCount: JSONObject, types: String) = {
    if (null != jsonCount && !jsonCount.isEmpty) {
      val allCountJson = new JSONObject()
      allCountJson.put("data", jsonCount)
      allCountJson.put("type", types)
      println("sendCount:" + allCountJson.toJSONString)
      simpleSend(new ProducerRecord[String, String](Config.getProp(Config.KAFKA_SEND_DATA_QUALITY_TOPIC, "pay_data_quality"), allCountJson.toJSONString));
    }
  }

}
