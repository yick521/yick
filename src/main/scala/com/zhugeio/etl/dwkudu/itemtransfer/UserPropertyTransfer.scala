package com.zhugeio.etl.dwkudu.itemtransfer

import com.zhugeio.etl.dwkudu.Config
import com.zhugeio.etl.dwkudu.cache.FrontCache.openCdpAppidMap

import java.sql.Timestamp
import com.zhugeio.etl.dwkudu.common.{CollectionUtils, ZGMethod}
import com.zhugeio.etl.dwkudu.service.MsgTransfer
import org.json.JSONObject

import scala.collection.{Map, mutable}
import scala.collection.mutable.{ArrayBuffer, HashMap}

/**
  * Created by ziwudeng on 12/21/16.
  */
object UserPropertyTransfer extends Transfer {

  override def transfer(context: TransferContext, item: JSONObject, eqidKeys: collection.Map[String, String], toKafkaJson: com.alibaba.fastjson.JSONObject): Map[String, Seq[String]] = {

    val result = new mutable.HashMap[String, ArrayBuffer[String]]()
    val base = item.getJSONObject("pr")
    val Property = ZGMethod.getProperty(base)
    val content: Map[String, String] = ZGMethod.transformF(base)

    val zgid = content.getOrElse("$zg_zgid", "\\N") //诸葛id;
    val uid = content.getOrElse("$zg_uid", "\\N") //注册用户id
    val time = ZGMethod.TimeStamp2Date(
      content.getOrElse("$ct", "\\N").toString,
      content.getOrElse("$tz", "\\N").toString) //UTC时间

    if ((time == "\\N")) {
      return Map.empty
    }

    if (ZGMethod.isNullOrEmpty(zgid) || ZGMethod.isNullOrEmpty(uid)) {
      return Map.empty
    }

    if (Property.nonEmpty) {
      for (property <- Property) {
        var line = ""
        if (openCdpAppidMap.contains(context.appid)) {
          line = getCdpCustomProperty(property, content, context.platform, zgid, uid, time, toKafkaJson, context.appid)
        } else {
          line = getCustomProperty(property, content, context.platform, zgid, uid, time, toKafkaJson, context.appid)
        }
        if (line != null) {
          addLine(result, context.appid, line);
        }
      }
    }

    if (content.getOrElse("$cuid", -1) != -1) {
      var line = ""
      if (openCdpAppidMap.contains(context.appid)) {
        line = getCdpAppUserId(content, context.platform, zgid, uid, time, toKafkaJson, context.appid)
      } else {
        line = getAppUserId(content, context.platform, zgid, uid, time, toKafkaJson, context.appid)
      }
      addLine(result, context.appid, line);
    }
    result
  }

  def addLine(result: mutable.HashMap[String, ArrayBuffer[String]], appid: Integer, line: String): Unit = {
    CollectionUtils.mergeMap(result, Map("b_user_property-" + appid -> List(line)))
  }


  def getCustomProperty(property: String, content: Map[String, String], platform: Integer, zgid: String, uid: String, time: String, toKafkaJson: com.alibaba.fastjson.JSONObject, appid: Integer): String = {
    val upid = content.getOrElse("$zg_upid#" + property, "\\N")
    if (upid != "\\N") {
      val upname = ZGMethod.ensureDBTextLength(256, property.toString.substring(1, property.toString.length))
      val uvalue = ZGMethod.ensureDBTextLength(256, content.getOrElse(property, "\\N"))
      var list = new ArrayBuffer[Any]()
      list += zgid
      list += upid //用户属性id
      list += uid
      list += upname //用户属性名
      list += ZGMethod.ensureDBTextLength(256, content.getOrElse("$zg_uptp#" + property, "\\N")) //用户属性数据类型
      list += uvalue //用户属性值
      list += platform // 平台
      list += Timestamp.valueOf(time).getTime / 1000 + ""
      //发kafka数据
      val dataArr = toKafkaJson.getJSONArray("data")
      var dataJson = new com.alibaba.fastjson.JSONObject()
      var colList = List("zg_id", "property_id", "user_id", "property_name", "property_data_type", "property_value", "platform", "last_update_date")
      val tuples: List[(String, Any)] = colList.zip(list)
      for (elem <- tuples) {
        if (!"\\N".equals(elem._2)) {
          dataJson.put(elem._1, elem._2)
        }
      }
      dataJson.put("table_name", "b_user_property_" + appid)
      dataArr.add(dataJson)
      toKafkaJson.put("data", dataArr);
      //毫秒级时间
      toKafkaJson.put("ct", Timestamp.valueOf(time).getTime)
      toKafkaJson.put("pt", System.currentTimeMillis())
      //写kudu数据
      list.mkString("\t")
    } else {
      null
    }
  }

  def getCdpCustomProperty(property: String, content: Map[String, String], platform: Integer, zgid: String, uid: String, time: String, toKafkaJson: com.alibaba.fastjson.JSONObject, appid: Integer): String = {
    val upid = content.getOrElse("$zg_upid#" + property, "\\N")
    if (upid != "\\N") {
      val upname = ZGMethod.ensureDBTextLength(256, property.toString.substring(1, property.toString.length))
      val uvalue = ZGMethod.ensureDBTextLength(256, content.getOrElse(property, "\\N"))
      var list = new ArrayBuffer[Any]()
      list += zgid
      list += upid //用户属性id
      list += uvalue //用户属性值
      list += uid
      list += upname //用户属性名
      list += ZGMethod.ensureDBTextLength(256, content.getOrElse("$zg_uptp#" + property, "\\N")) //用户属性数据类型
      list += platform // 平台
      list += Timestamp.valueOf(time).getTime / 1000 + ""
      //发kafka数据
      val dataArr = toKafkaJson.getJSONArray("data")
      val dataJson = new com.alibaba.fastjson.JSONObject()
      val colList = List("zg_id", "property_id", "user_id", "property_name", "property_data_type", "property_value", "platform", "last_update_date")
      val tuples: List[(String, Any)] = colList.zip(list)
      for (elem <- tuples) {
        if (!"\\N".equals(elem._2)) {
          dataJson.put(elem._1, elem._2)
        }
      }
      dataJson.put("table_name", "b_user_property_" + appid)
      dataArr.add(dataJson)
      toKafkaJson.put("data", dataArr);
      //毫秒级时间
      toKafkaJson.put("ct", Timestamp.valueOf(time).getTime)
      toKafkaJson.put("pt", System.currentTimeMillis())
      list.mkString("\t")
    } else {
      null
    }
  }


  def getAppUserId(content: Map[String, String], platform: Integer, zgid: String, uid: String, time: String, toKafkaJson: com.alibaba.fastjson.JSONObject, appid: Integer): String = {
    val uvalue = ZGMethod.ensureDBTextLength(256, content.getOrElse("$cuid", "\\N"))
    val list = new ArrayBuffer[Any]()
    list += zgid
    list += "-1" //用户属性id
    list += uid
    list += "app_user_id" //用户属性名
    list += "string" //用户属性数据类型
    list += uvalue //用户属性值
    list += platform //平台
    list += Timestamp.valueOf(time).getTime / 1000 + ""
    //发kafka数据
    val dataArr = toKafkaJson.getJSONArray("data")
    var dataJson = new com.alibaba.fastjson.JSONObject()
    var colList = List("zg_id", "property_id", "user_id", "property_name", "property_data_type", "property_value", "platform", "last_update_date")
    val tuples: List[(String, Any)] = colList.zip(list)
    for (elem <- tuples) {
      if (!"\\N".equals(elem._2)) {
        dataJson.put(elem._1, elem._2)
      }
    }
    dataJson.put("table_name", "b_user_property_" + appid)
    dataArr.add(dataJson)
    toKafkaJson.put("data", dataArr);
    //毫秒级时间
    toKafkaJson.put("ct", Timestamp.valueOf(time).getTime)
    toKafkaJson.put("pt", System.currentTimeMillis())
    //写kudu数据
    list.mkString("\t")
  }

  def getCdpAppUserId(content: Map[String, String], platform: Integer, zgid: String, uid: String, time: String, toKafkaJson: com.alibaba.fastjson.JSONObject, appid: Integer): String = {
    val uvalue = ZGMethod.ensureDBTextLength(256, content.getOrElse("$cuid", "\\N"))
    val list = new ArrayBuffer[Any]()
    list += zgid
    list += "-1" //用户属性id
    list += uvalue //用户属性值
    list += uid
    list += "app_user_id" //用户属性名
    list += "string" //用户属性数据类型
    list += platform //平台
    list += Timestamp.valueOf(time).getTime / 1000 + ""
    //发kafka数据
    val dataArr = toKafkaJson.getJSONArray("data")
    var dataJson = new com.alibaba.fastjson.JSONObject()
    var colList = List("zg_id", "property_id", "user_id", "property_name", "property_data_type", "property_value", "platform", "last_update_date")
    val tuples: List[(String, Any)] = colList.zip(list)
    for (elem <- tuples) {
      if (!"\\N".equals(elem._2)) {
        dataJson.put(elem._1, elem._2)
      }
    }
    dataJson.put("table_name", "b_user_property_" + appid)
    dataArr.add(dataJson)
    toKafkaJson.put("data", dataArr);
    //毫秒级时间
    toKafkaJson.put("ct", Timestamp.valueOf(time).getTime)
    toKafkaJson.put("pt", System.currentTimeMillis())
    //写kudu数据
    list.mkString("\t")
  }


}
