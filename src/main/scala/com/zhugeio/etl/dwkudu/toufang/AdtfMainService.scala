package com.zhugeio.etl.dwkudu.toufang

import com.alibaba.fastjson.{JSON, JSONObject}
import com.zhugeio.etl.dwkudu.{Config, ZGMessage}
import com.zhugeio.etl.dwkudu.dao.KuduDao
import org.apache.commons.lang3.StringUtils
import org.apache.log4j.Logger

import java.util
import scala.collection.mutable.{ArrayBuffer, ListBuffer}

/**
  * Created by ziwudeng on 12/21/16.
  */
object AdtfMainService {
  val tables = Config.getProp("adtf.tables").split(",")
  var convertEvent = tables(0) //toufang_convert_event_a
  var adUser = tables(1) //toufang_ad_user_a
  var adClick = tables(2) //toufang_ad_click_a

  val impalaDB = Config.getProp(Config.IMPALA_DB)

  val logger = Logger.getLogger(this.getClass)

  def process(msgs: ListBuffer[ZGMessage]): Unit = {
    insertKudu(msgs)
  }


  /**
    * 向kudu插入数据
    */
  def insertKudu(msgs: ListBuffer[ZGMessage]): Unit = {
    val convertKuduData = new util.ArrayList[String]()
    val adClickKuduData = new util.ArrayList[String]()
    msgs.foreach(msg => {
      var json = new JSONObject()
      try {
        json = JSON.parseObject(msg.rawData)
      } catch {
        case e: Exception => {
          println("AdtfMainService.insertKudu json解析异常：\n" + msg.rawData)
        }
      }
      if (json.size() > 0) {
        var tableName = json.getString("tableName")
        if ("toufang_convert_event".equals(tableName)) {
          addConvertKuduData(json, convertKuduData)
        }
        if ("toufang_ad_click".equals(tableName)) {
          addAdClickKuduData(json, adClickKuduData)
        }
      }
    })
    if (convertKuduData.size() > 0) {
//      println("convertKuduData:"+convertKuduData)
      KuduDao.handleUpsert("impala::zanalytics." + convertEvent, convertKuduData)
    }
    if (adClickKuduData.size() > 0) {
//      println("adClickKuduData:"+adClickKuduData)
      KuduDao.handleUpsert("impala::zanalytics." + adClick, adClickKuduData)
    }
  }

  /**
    * 添加待写入 toufang_convert_event 表的数据
    */
  def addConvertKuduData(json: JSONObject, convertKuduData: util.ArrayList[String]): Unit = {
    //val dataItemMap = msg.data.get("data").asInstanceOf[java.util.Map[String, java.lang.Object]]
    val dataJSon = json.getJSONObject("data")
    var sb = new StringBuilder()
    //"28\t45\t174\t153\t3272\t1662996884898\t1743775550555143\t【事件管理联调模版计划(勿删，删除会造成重大事故)】oCPM_07_07_21:10:441743775550555143\t0\t测试事件\t2\t\t1"
    sb.append(dataJSon.get("zg_appid")).append("\t")
      .append(dataJSon.get("zg_id")).append("\t")
      .append(dataJSon.get("lid")).append("\t")
      .append(dataJSon.get("channel_id")).append("\t")
      .append(dataJSon.get("zg_eid")).append("\t")
      .append(dataJSon.get("event_time")).append("\t")
      .append(dataJSon.get("channel_adgroup_id")).append("\t")
      .append(if (dataJSon.get("channel_adgroup_name") == "") " " else dataJSon.get("channel_adgroup_name")).append("\t")
      .append(dataJSon.get("click_time")).append("\t")
      .append(if (dataJSon.get("event_name") == "") " " else dataJSon.get("event_name")).append("\t")
      .append(if (dataJSon.get("channel_event") == "") " " else dataJSon.get("channel_event")).append("\t")
      .append(if (dataJSon.get("match_json") == "") " " else dataJSon.get("match_json")).append("\t")
      .append(dataJSon.get("frequency")).append("\t")
      .append(if (dataJSon.get("utm_campaign") == "") " " else dataJSon.get("utm_campaign")).append("\t")
      .append(if (dataJSon.get("utm_source") == "") " " else dataJSon.get("utm_source")).append("\t")
      .append(if (dataJSon.get("utm_medium") == "") " " else dataJSon.get("utm_medium")).append("\t")
      .append(if (dataJSon.get("utm_term") == "") " " else dataJSon.get("utm_term")).append("\t")
      .append(if (dataJSon.get("utm_content") == "") " " else dataJSon.get("utm_content"))

    convertKuduData.add(sb.toString())
  }

  /**
    * 添加待写入 toufang_ad_click 表的数据
    */
  def addAdClickKuduData(json: JSONObject, adClickKuduData: util.ArrayList[String]): Unit = {
    var sb = new StringBuilder()
    val dataJSon = json.getJSONObject("data")
    if (dataJSon.containsKey("value_ad_data")) {
      val adDataJson = dataJSon.getJSONObject("value_ad_data")
      //匹配上zgid的广告信息
      val keyAdData = dataJSon.getString("key_ad_data")
      //adtfdata:${appId}:${zgid}:${adms.ct}
      val split = keyAdData.split(":")
      var appId = split(1)
      var zgid = split(2)
      var click_time = split(3)
      sb
        .append(appId).append("\t")
        .append(click_time).append("\t")
        .append(" ").append("\t")
        .append(" ").append("\t")
        .append(zgid).append("\t")
        .append(if (StringUtils.isEmpty(dataJSon.getString("key_ad_data"))) " " else dataJSon.getString("key_ad_data")).append("\t")
        .append(if (StringUtils.isEmpty(dataJSon.getString("other_key"))) " " else dataJSon.getString("other_key")).append("\t") //
        .append(" ").append("\t")
        .append(" ").append("\t")
        .append(" ").append("\t")
        .append(" ").append("\t")
        .append(" ").append("\t")
        .append(if (StringUtils.isEmpty(dataJSon.getString("key_ad_time"))) " " else dataJSon.getString("key_ad_time")).append("\t")
        .append(if (StringUtils.isEmpty(dataJSon.getString("value_ad_time"))) " " else dataJSon.getString("value_ad_time")).append("\t")
        .append(if (StringUtils.isEmpty(dataJSon.getString("value_ad_data"))) " " else dataJSon.getString("value_ad_data")).append("\t")
        .append(if (StringUtils.isEmpty(dataJSon.getString("key_ad_lid"))) " " else dataJSon.getString("key_ad_lid")).append("\t")
        .append(if (StringUtils.isEmpty(dataJSon.getString("value_ad_lid"))) " " else dataJSon.getString("value_ad_lid")).append("\t")
        .append("appid_zgid").append("\t") // key_type
        .append(if (StringUtils.isEmpty(adDataJson.getString("lid"))) " " else adDataJson.getString("lid")).append("\t")
        .append(System.currentTimeMillis()).append("\t")
    } else {
      if (dataJSon.containsKey("ip_ua_key")) {
        val click_time = if (StringUtils.isEmpty(dataJSon.getString("click_time"))) " " else dataJSon.getString("click_time")
        val ip_ua_key = if (StringUtils.isEmpty(dataJSon.getString("ip_ua_key"))) " " else dataJSon.getString("ip_ua_key")
        var muid_key = " "

        if (StringUtils.isEmpty(dataJSon.getString("channel_click_id_key"))) {
          muid_key = dataJSon.getString("channel_click_id_key")
        } else if (StringUtils.isEmpty(dataJSon.getString("muid_key"))) {
          muid_key = dataJSon.getString("muid_key")
        } else if (StringUtils.isEmpty(dataJSon.getString("idfa_key"))) {
          muid_key = dataJSon.getString("idfa_key")
        } else if (StringUtils.isEmpty(dataJSon.getString("imei_key"))) {
          muid_key = dataJSon.getString("imei_key")
        } else if (StringUtils.isEmpty(dataJSon.getString("android_id_key"))) {
          muid_key = dataJSon.getString("android_id_key")
        } else if (StringUtils.isEmpty(dataJSon.getString("oaid_key"))) {
          muid_key = dataJSon.getString("oaid_key")
        }


        sb
          .append(if (StringUtils.isEmpty(dataJSon.getString("zg_appid"))) " " else dataJSon.getString("zg_appid")).append("\t")
          .append(click_time).append("\t")
          .append(s"${ip_ua_key}:${click_time}").append("\t")
          .append(s"${muid_key}:${click_time}").append("\t")
          .append(" ").append("\t")
          .append(" ").append("\t")
          .append(if (StringUtils.isEmpty(dataJSon.getString("other_key"))) " " else dataJSon.getString("other_key")).append("\t") //other_key
          .append(" ").append("\t")
          .append(ip_ua_key).append("\t")
          .append(muid_key).append("\t")
          .append(dataJSon.toJSONString).append("\t")
          .append(if (StringUtils.isEmpty(dataJSon.getString("is_delete"))) " " else dataJSon.getString("is_delete")).append("\t")
          .append(" ").append("\t")
          .append(" ").append("\t")
          .append(" ").append("\t")
          .append(" ").append("\t")
          .append(" ").append("\t")
          .append("appid_muid_or_ip").append("\t") //key_type
          .append(if (StringUtils.isEmpty(dataJSon.getString("lid"))) " " else dataJSon.getString("lid")).append("\t")
          .append(System.currentTimeMillis()).append("\t")
      }
    }
    adClickKuduData.add(sb.toString())
  }
}
