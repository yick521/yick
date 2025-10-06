package com.zhugeio.etl.dwkudu.itemtransfer

import com.zhugeio.etl.dwkudu.common.ZGMethod
import org.json.JSONObject
import java.sql.Timestamp

import com.zhugeio.etl.dwkudu.service.MsgTransfer

import scala.collection.Map
import scala.collection.mutable.ArrayBuffer

/**
  * Created by ziwudeng on 12/21/16.
  */
object UserTransfer extends Transfer {

  override def transfer(context: TransferContext, item: JSONObject, eqidKeys: collection.Map[String, String], toKafkaJson: com.alibaba.fastjson.JSONObject): Map[String, Seq[String]] = {
    val base = item.getJSONObject("pr")
    val content: Map[String, String] = ZGMethod.transformF(base)
    val time = ZGMethod.TimeStamp2Date(
      content.getOrElse("$ct", "\\N").toString,
      content.getOrElse("$tz", "\\N").toString) //开始时间
    val zgDid = content.getOrElse("$zg_did", "\\N")
    val zgZgid = content.getOrElse("$zg_zgid", "\\N")
    if ((time == "\\N")) {
      return Map.empty
    }

    if (ZGMethod.isNullOrEmpty(zgDid) || ZGMethod.isNullOrEmpty(zgZgid)) {
      return Map.empty
    }

    val list = new ArrayBuffer[Any]()
    list += zgDid //设备id
    list += zgZgid //诸葛id
    list += content.getOrElse("$zg_uid", "\\N") //注册用户id
    list += (if (time.equals("\\N")) "\\N" else Timestamp.valueOf(time).getTime / 1000 + "")
    list += context.platform //平台
    //发kafka数据
    val dataArr = toKafkaJson.getJSONArray("data")
    var dataJson = new com.alibaba.fastjson.JSONObject()
    var colList = List("device_id", "zg_id", "user_id", "begin_date", "platform")
    val tuples: List[(String, Any)] = colList.zip(list)
    for (elem <- tuples) {
      if (!"\\N".equals(elem._2)) {
        dataJson.put(elem._1, elem._2)
      }
    }
    dataJson.put("table_name", "b_user_" + context.appid)
    dataArr.add(dataJson)
    toKafkaJson.put("data", dataArr);
    //毫秒级时间
    toKafkaJson.put("ct", Timestamp.valueOf(time).getTime)
    toKafkaJson.put("pt", System.currentTimeMillis())

    //写kudu数据
    Map("b_user-" + context.appid -> List(list.mkString("\t")))
  }

}
