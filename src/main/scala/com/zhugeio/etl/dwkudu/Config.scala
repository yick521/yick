package com.zhugeio.etl.dwkudu

import java.io.{BufferedReader, FileInputStream, InputStreamReader}
import java.util.Properties

/**
  * Created by ziwudeng on 12/21/16.
  */
object Config {

  val WITTE_EVENT_ATTR_EID_PARTITION = "write.event.attr.eid.partition"

  val WITTE_EVENT_ALL_FLAG = "write.event.all.flag"

  val KAFKA_SASL_USERNAME = "kafka.sasl.username"

  val KAFKA_SASL_PASSWORD = "kafka.sasl.password"

  val KAFKA_BUFFER_MEMORY = "kafka.buffer.memory"

  val KAFKA_SEND_OPEN = "kafka.send.open"

  val KAFKA_SEND_TOPIC = "kafka.send.topic"

  val KAFKA_SEND_DATA_QUALITY_TOPIC = "kafka.send.data.quality.topic"

  val KAFKA_SEND_DATA_QUALITY_GROUP_ID = "kafka.send.data.quality.group.id"

  val KAFKA_PRODUCER_NUMBER = "kafka.producer.singles";

  val KAFKA_SEND_BROKERS = "kafka.send.brokers"


  val KAFKA_BROKERS = "kafka.brokers"

  val JEDIS_FILE = "redis.properties"

  val KAFKA_SOURCE_TOPIC = "kafka.sourceTopic"

  val KAFKA_GROUP_ID = "kafka.group.id"

  // val DATA_DIR = "data_dir"

  val EVENTIDS_SQL = "eventIds.sql"

  val IP_FILE = "ip_file"

  val WRITE_POOL = "write.pool"

  val KUDU_MASTER = "kudu.master"

  val BATCH_DATANUM = "batch.dataNum"

  val MUTATION_BUFFER = "mutation.buffer"

  val IMPALA_DB = "impala.db"

  val SUB_TIME = "subtime"

  val ADD_TIME = "addtime"

  val SDK_CONFIG_FLUSH = "sdk_config_flush"

  val BLACK_APPIDS = "blackAppIds"

  val EVENT_ATTR_LENGTH_LIMIT = "event_attr_length_limit"

  val BAIDU_URl = "baidu.url"

  val BAIDU_ID = "baidu_id"

  val BAIDU_KEY = "baidu_key"

  val WHITE_APPID = "white_appid"

  val REQUEST_SOCKETTIMEOUT = "requestSocketTimeout"

  val REQUEST_CONNECTTIMEOUT = "requestConnectTimeout"

  val MAX_RETRYNUM = "maxRetryNum"

  val BATCH_SIZE = "batchSize"

  val IP_FILE_DIR = "ip.file.dir"

  val RELOAD_IP_FILE = "reload.ip.file"

  val RELOAD_RATE_SECOND = "reload.rate.second"

  val IPV6_FILE_DIR = "ipv6.file.dir"

  val IPV6_LOAD = "ipv6.load"

  val RELOAD_IPV6_FILE = "reload.ipv6.file"

  val FLAG_HA = "flag.ha"

  val DEFAULTFS = "fs.defaultFS"

  val DFS_NAMESERVICES = "dfs.nameservices"

  val DFS_HA_NAMESPACE = "dfs.ha.namenodes.namespace"

  val RPCZ1 = "dfs.namenode.rpc-address.namespace.z1"

  val RPCZ2 = "dfs.namenode.rpc-address.namespace.z2"

  val SM4_PRIKEY_PATH = "sm4_priKey_path"

  val ENCRYPTION_TYPE = "encryption_type"

  val DORIS_HOST = "doris.host";

  val DORIS_DB = "doris.db";

  val DORIS_USER = "doris.user"

  val DORIS_PASSWORD = "doris.password"

  val DORIS_HTTP_PORT = "doris.http.port"

  val DBTYPE = "dbtype"

  val EXPIRED_MIN = "expired.min"

  val EXPIRED_COUNT = "expired.count"


  val properties = new Properties()

  properties.load(this.getClass.getClassLoader.getResourceAsStream("config.properties"))

  def getProp(key: String): String = {
    properties.getProperty(key);
  }

  def getProp(key: String, default: String): String = {
    properties.getProperty(key, default);
  }

  def getPropForIPFile(key: String): String = {
    properties.getProperty(key);
  }

  def getIntForIPFile(key: String): Int = {
    properties.getProperty(key).toInt
  }

  def getInt(key: String): Int = {
    properties.getProperty(key).toInt
  }

  def getInt(key: String, default: Int): Int = {
    properties.getProperty(key, String.valueOf(default)).toInt
  }

  def readFile(filename: String): String = {
    val ir = new BufferedReader(new InputStreamReader(new FileInputStream(filename)))
    ir.readLine()
  }

}
