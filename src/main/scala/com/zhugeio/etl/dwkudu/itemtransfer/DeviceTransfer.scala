package com.zhugeio.etl.dwkudu.itemtransfer

import java.sql.Timestamp

import com.zhugeio.etl.dwkudu.common.ZGMethod
import com.zhugeio.etl.dwkudu.service.MsgTransfer
import org.json.JSONObject

import scala.collection.Map
import scala.collection.mutable.ArrayBuffer

/**
  * Created by ziwudeng on 12/21/16.
  */
object DeviceTransfer extends Transfer {

  override def transfer(context: TransferContext, item: JSONObject, eqidKeys: collection.Map[String, String], toKafkaJson: com.alibaba.fastjson.JSONObject): Map[String, Seq[String]] = {
    var addcontent = ""
    val base = item.getJSONObject("pr")
    val content: collection.immutable.Map[String, String] = ZGMethod.transformF(base)

    val resolution = content.getOrElse("$rs", "\\N")

    val rscontainer = ZGMethod.parseRS(resolution)
    var st = "\\N"
    try {
      st = context.jo.getLong("st").toString
    } catch {
      case e: Exception => {
        st = content.getOrElse("$ct", "\\N").toString
      }
    }
    val time = ZGMethod.TimeStamp2Date(
      st,
      content.getOrElse("$tz", "\\N").toString) //开始时间

    val zgDid = content.getOrElse("$zg_did", "\\N")


    if (ZGMethod.isNullOrEmpty(zgDid)) {
      return Map.empty
    }


    val br = ZGMethod.ensureDBTextLength(256, content.getOrElse("$br", "\\N"))
    val dv = ZGMethod.ensureDBTextLength(256, content.getOrElse("$dv", "\\N"))
    var list = new ArrayBuffer[Any]()
    list += zgDid //设备id
    list += ZGMethod.ensureDBTextLength(256, context.did) //设备md5
    list += context.platform //平台
    list += "\\N" //device_type
    list += rscontainer.apply(0) //水平像素
    list += rscontainer.apply(1) //垂直像素
    if (2 == context.platform.toInt) {
      list += "Apple" //设备商标
    } else {
      list += br //设备商标
    }
    list += dv //设备型号
    list += ZGMethod.ensureDBTextLength(256, content.getOrElse("$rs", "\\N")) //设备分辨率
    list += "\\N" //phone
    list += ZGMethod.ensureDBTextLength(256, content.getOrElse("$imei", "\\N")) //移动设备标识
    list += "\\N" //mac地址
    list += content.getOrElse("$jail", "\\N") //是否越狱
    list += content.getOrElse("$private", "\\N") //是否断开
    list += ZGMethod.ensureDBTextLength(256, content.getOrElse("$lang", "\\N")) //语言
    list += ZGMethod.ensureDBTextLength(256, content.getOrElse("$tz", "\\N")) //时区
    list += ZGMethod.ensureDBTextLength(256, content.getOrElse("$zs", "\\N")) //视频采集开启标志zgsee
    list += "\\N" //attr2
    list += "\\N" //attr3
    list += "\\N" //attr4
    list += "\\N" //attr5
    list += (if (time.equals("\\N")) time else Timestamp.valueOf(time).getTime / 1000 + "")

    //发kafka数据
    val dataArr = toKafkaJson.getJSONArray("data")
    var dataJson = new com.alibaba.fastjson.JSONObject()
    var colList = List("device_id", "device_md5", "platform", "device_type", "l", "h", "device_brand", "device_model", "resolution", "phone", "imei", "mac", "is_prison_break", "is_crack", "language", "timezone", "attr1", "attr2", "attr3", "attr4", "attr5", "last_update_date")
    val tuples: List[(String, Any)] = colList.zip(list)
    for (elem <- tuples) {
      if (!"\\N".equals(elem._2)) {
        dataJson.put(elem._1, elem._2)
      }
    }
    dataJson.put("table_name", "b_device_" + context.appid)
    dataArr.add(dataJson)
    toKafkaJson.put("data", dataArr);
    //毫秒级时间
    if (!time.equals("\\N")) {
      toKafkaJson.put("ct", Timestamp.valueOf(time).getTime)
    }
    toKafkaJson.put("pt", System.currentTimeMillis())
    //写kudu数据
    Map("b_device-" + context.appid -> List(list.mkString("\t")))
  }
}
