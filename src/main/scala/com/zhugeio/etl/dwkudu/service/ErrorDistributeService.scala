package com.zhugeio.etl.dwkudu.service

import com.alibaba.fastjson.JSONObject
import com.zhugeio.etl.dwkudu.Config
import com.zhugeio.etl.dwkudu.common.ZGMethod.getDay
import com.zhugeio.etl.dwkudu.common.{TableNameUtil, ToolUtil, ZGMethod}
import com.zhugeio.etl.dwkudu.itemtransfer.EventAttrTransfer.getMD5Str
import com.zhugeio.etl.dwkudu.itemtransfer.TransferContext
import com.zhugeio.tool.commons.{Dims, JsonUtil}
import org.apache.kafka.clients.producer.ProducerRecord

import java.math.BigInteger
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util
import scala.collection.JavaConverters._
import scala.collection.Map
import scala.collection.mutable.ListBuffer


/**
  * Created by ziwudeng on 9/18/16.
  */
object ErrorDistributeService {

  val data_count_type = "data-count"

  val success_count_key = "success_count"

  val error_count_key = "error_count"

  val error_Log_Type = "error-log"

  val dbtype = Config.getInt(Config.DBTYPE, 1)


  def getMD5Str(str: String): String = {
    val md5 = MessageDigest.getInstance("MD5")
    val bytes = str.getBytes(StandardCharsets.UTF_8)
    md5.update(bytes, 0, bytes.length)
    new BigInteger(1, md5.digest()).toString(16).toLowerCase()
  }

  def writeSuccessCount2SSDB(map: collection.Map[String, collection.Seq[String]]): Unit = {
    val jsonCount = new JSONObject()
    map.foreach(m => {
      val key = m._1
      val value = m._2
      val appId = MsgWriter.getAppId(key)
      val tableName = MsgWriter.getTableName(key)
      val tableType = TableNameUtil.getTableType(tableName)
      if (dbtype == 2) {
        if (TableNameUtil.B_USER_EVENT_ATTR_DORIS.equals(tableType)) {
          val currentDay = ZGMethod.getDay
          val kuduData = MsgWriter.handleUniq(value).asJava;
          val dataNum = kuduData.size()
          for (i <- 0 until dataNum) {
            val dataArr = kuduData.get(i).split("\t")
            val eventName = dataArr(9)
            val plat = dataArr(10)
            val successCountKey = success_count_key + "#" + appId + ":" + currentDay + ":" + plat + ":" + eventName
            if (!"\\N".equals(eventName)) {
              if (jsonCount.containsKey(successCountKey)) {
                jsonCount.put(successCountKey, jsonCount.getIntValue(successCountKey) + 1)
              } else {
                jsonCount.put(successCountKey, 1)
              }
            }
          }
        }
      } else {
        if (TableNameUtil.B_USER_EVENT_ALL.equals(tableType)) {
          val currentDay = ZGMethod.getDay
          val kuduData = MsgWriter.handleUniq(value).asJava;
          val dataNum = kuduData.size()
          for (i <- 0 until dataNum) {
            val dataArr = kuduData.get(i).split("\t")
            val eventName = dataArr(8)
            val plat = dataArr(10)
            val successCountKey = success_count_key + "#" + appId + ":" + currentDay + ":" + plat + ":" + eventName
            if (!"\\N".equals(eventName)) {
              if (jsonCount.containsKey(successCountKey)) {
                jsonCount.put(successCountKey, jsonCount.getIntValue(successCountKey) + 1)
              } else {
                jsonCount.put(successCountKey, 1)
              }
            }
          }
        }
      }
    })
    DistributeService.sendCount(jsonCount, data_count_type)
  }

  def distributeErrorMsg(errorCode: Int, errorMsg: String, context: TransferContext, content: Map[String, String]): Unit = {
    val errorMsgJson = new JSONObject()
    val dataJson = new JSONObject()
    val jsonCount = new JSONObject();
    val appId = context.appid
    val contextObject = context.jo
    val plat = contextObject.getInt("plat")
    val eventName = content.getOrElse("$eid", "\\N")
    val key = error_count_key + "#" + appId + ":" + getDay + ":" + plat + ":" + eventName
    jsonCount.put(key, 1)
    dataJson.put("app_id", appId)
    dataJson.put("error_code", errorCode)
    dataJson.put("data_json", contextObject.toString())
    dataJson.put("data_md5", getMD5Str(contextObject.toString()))
    dataJson.put("error_md5", getMD5Str(errorMsg))
    dataJson.put("log_utc_date", System.currentTimeMillis())
    dataJson.put("log_utc_day_id", getDay)
    dataJson.put("event_begin_date", String.valueOf(content.getOrElse("$ct", 0)))
    dataJson.put("pl", contextObject.getString("pl"))
    dataJson.put("sdk", contextObject.getString("sdk"))
    dataJson.put("platform", contextObject.getInt("plat"))
    dataJson.put("pro_flag", 0) // 1表示事件属性相关错误日志标识
    dataJson.put("event_name", eventName)
    dataJson.put("error_msg", errorMsg)
    errorMsgJson.put("data", dataJson)
    errorMsgJson.put("type", error_Log_Type)
    DistributeService.distributeErrorMsg(errorMsgJson)
    DistributeService.sendCount(jsonCount, data_count_type)
  }
}
