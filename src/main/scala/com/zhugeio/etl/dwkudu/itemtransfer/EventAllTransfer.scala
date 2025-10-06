package com.zhugeio.etl.dwkudu.itemtransfer

import com.zhugeio.etl.dwkudu.Config
import com.zhugeio.etl.dwkudu.cache.FrontCache

import java.sql.Timestamp
import java.text.SimpleDateFormat
import java.util.Calendar
import com.zhugeio.etl.dwkudu.common.ZGMethod
import com.zhugeio.etl.dwkudu.common.ZGMethod._
import com.zhugeio.etl.dwkudu.dao.FrontDao
import com.zhugeio.etl.dwkudu.service.MsgTransfer
import iptransform._
import org.apache.commons.lang.StringUtils
import org.json.JSONObject

import scala.collection.Map
import scala.collection.mutable.ArrayBuffer

/** a
  * Created by ziwudeng on 12/21/16.
  */
object EventAllTransfer extends Transfer {
  val JS_SDK = 3
  val WXA_SDK = 4

  override def transfer(context: TransferContext, item: JSONObject, eqidKeys: collection.Map[String, String], toKafkaJson: com.alibaba.fastjson.JSONObject): Map[String, Seq[String]] = {
    var paramMap = scala.collection.mutable.HashMap[String, String]()
    val base = item.getJSONObject("pr")
    val content: Map[String, String] = ZGMethod.transformF(base)
    val tmp = ZGMethod.getBeginDayTime(
      content.getOrElse("$ct", "\\N").toString,
      content.getOrElse("$tz", "\\N").toString)

    var tmpeid = ""

    if (content.getOrElse("$zg_eid", -100) == -1) {
      tmpeid = "st"
    } else if (content.getOrElse("$zg_eid", -100) == -2) {
      tmpeid = "se"
    } else {
      tmpeid = content.getOrElse("$eid", "\\N").toString
    }

    var guojia = ""
    var shengfeng = ""
    var chengshi = ""

    if (context.ipResult(0).equals("") || context.ipResult(0) == null) {
      guojia = "\\N"
    } else {
      guojia = context.ipResult(0)
    }

    if (context.ipResult(1).equals("") || context.ipResult(1) == null) {
      shengfeng = "\\N"
    } else {
      shengfeng = context.ipResult(1)
    }

    if (context.ipResult(2).equals("") || context.ipResult(2) == null) {
      chengshi = "\\N"
    } else {
      chengshi = context.ipResult(2)
    }

    val tmpob = context.ur.getOperatingSystem().toString.split("_")

    var operate = tmpob.apply(0)

    var operatebrand = "\\N"
    if (ZGMethod.checkNum(tmpob.apply(tmpob.length - 1))) {
      operatebrand = ZGMethod.ensureDBTextLength(9, tmpob.apply(tmpob.length - 1))
    } else {
      operatebrand = "\\N"
    }

    if (context.platform != JS_SDK && context.platform != WXA_SDK) {
      operate = ZGMethod.ensureDBTextLength(256, content.getOrElse("$os", "\\N"));
      operatebrand = ZGMethod.ensureDBTextLength(9, ZGMethod.getIntversion(content.getOrElse("$ov", "\\N")))
    }
    var browser = ""
    if (context.ur.getBrowser != null) {
      browser = context.ur.getBrowser.toString
    } else {
      browser = "\\N"
    }
    var browserbrand = ""
    if (context.ur.getBrowserVersion != null) {
      browserbrand = ZGMethod.ensureDBTextLength(9, context.ur.getBrowserVersion.toString.split("\\.").apply(0))
    } else {
      browserbrand = "\\N"
    }
    val time = ZGMethod.TimeStamp2Date(
      content.getOrElse("$ct", "\\N").toString,
      content.getOrElse("$tz", "\\N").toString) //开始时间

    /*val utctime =  ZGMethod.TimeStamp2UtcDate(
      content.getOrElse("$ct", "\\N").toString,
      content.getOrElse("$tz", "\\N").toString) //UTC时间*/

    var utctime = content.getOrElse("$tz", "\\N").toString //UTC时间


    if (time == "\\N" || utctime == "\\N" || MsgTransfer.isExpireTime(context, time)) {
      return Map.empty
    }
    utctime = String.valueOf(System.currentTimeMillis())

    val zgZgid = content.getOrElse("$zg_zgid", "\\N")
    val zgDid = content.getOrElse("$zg_did", "\\N")
    val zgEid = content.getOrElse("$zg_eid", "\\N")
    if (ZGMethod.isNullOrEmpty(zgZgid) || ZGMethod.isNullOrEmpty(zgEid) || ZGMethod.isNullOrEmpty(zgDid)) {
      return Map.empty
    }

    if (ZGMethod.isNullOrEmpty(tmp.getOrElse("hour", "\\N")) || ZGMethod.isNullOrEmpty(tmp.getOrElse("day", "\\N")) || ZGMethod.isNullOrEmpty(tmp.getOrElse("mill", "\\N"))) {
      return Map.empty
    }

    val current_url = ZGMethod.ensureDBTextLength(1088, content.getOrElse("$url", "\\N"))
    val refererrer_url = ZGMethod.ensureDBTextLength(1088, content.getOrElse("$ref", "\\N"))
    val website = ZGMethod.ensureDBTextLength(1088, content.getOrElse("$referrer_domain", "\\N"))
    val ipString = context.ip
    var source = ZGMethod.ensureDBTextLength(256, content.getOrElse("$utm_source", "\\N"))
    var medium = ZGMethod.ensureDBTextLength(256, content.getOrElse("$utm_medium", "\\N"))
    val campaign = ZGMethod.ensureDBTextLength(256, content.getOrElse("$utm_campaign", "\\N"))
    val utmcontent = ZGMethod.ensureDBTextLength(256, content.getOrElse("$utm_content", "\\N"))
    var utm_term = content.getOrElse("$utm_term", "\\N")
    val eqid = content.getOrElse("$eqid", "\\N")
    if (ZGMethod.isNullOrEmpty(source) && ZGMethod.isNullOrEmpty(medium) && ZGMethod.isNullOrEmpty(campaign) && ZGMethod.isNullOrEmpty(utmcontent) && ZGMethod.isNullOrEmpty(utm_term)) {

      if (website.contains(WWW_SOGOU_COM) || website.contains(WWW_BAIDU_COM) || website.contains(CN_BING_COM) || website.contains(WWW_SO_COM) || website.contains(M_SM_CN) || website.contains(WWW_GOOGLE_COM) || website.contains(WWW_GOOGLE_CO)) {
        medium = "搜索自然流量"
        source = website
        if (eqid == "\\N") {
          utm_term = getUtmTrem(utm_term, refererrer_url)
        } else {
          utm_term = eqidKeys.getOrElse(eqid, "\\N")
        }
      } else {
        if (ZGMethod.isNullOrEmpty(refererrer_url)) {
          medium = "\\N"
          source = "\\N"
        } else {
          medium = "引荐"
          source = website
          if (ZGMethod.isNullOrEmpty(utm_term)) {
            if (eqid == "\\N") {
              utm_term = getUtmTrem(utm_term, refererrer_url)
            } else {
              utm_term = eqidKeys.getOrElse(eqid, "\\N")
            }
          }
        }

      }


    } else {
      source = ZGMethod.ensureDBTextLength(256, content.getOrElse("$utm_source", website))
    }
    val utmType = content.getOrElse("$utm_type", "\\N")
    val openType = ZGMethod.checkOpenType(utmType)
    val term = ZGMethod.ensureDBTextLength(256, utm_term)
    val appversion = ZGMethod.ensureDBTextLength(256, content.getOrElse("$vn", "\\N"))
    val channel = ZGMethod.ensureDBTextLength(256, content.getOrElse("$cn", "\\N"))
    val mccmnc = ZGMethod.ensureDBIntLength(256, content.getOrElse("$cr", "\\N"))
    val network = ZGMethod.ensureNetwork(content.getOrElse("$net", "\\N"))

    val list = new ArrayBuffer[Any]()
    list += content.getOrElse("$zg_zgid", "\\N") //诸葛id
    list += content.getOrElse("$zg_sid", "\\N") //会话id
    list += ZGMethod.ensureDBTextLength(256, content.getOrElse("$uuid", "\\N")) //区分同一时刻触发同一事件
    list += content.getOrElse("$zg_eid", "\\N") //事件id
    list += Timestamp.valueOf(time).getTime / 1000 + ""
    list += tmp.getOrElse("hour", "00") + "0" + tmp.getOrElse("mill", "000") //组合时间
    list += content.getOrElse("$zg_did", "\\N") //设备id
    list += content.getOrElse("$zg_uid", "\\N") //注册用户id
    list += ZGMethod.ensureDBTextLength(256, tmpeid) //事件名
    list += tmp.getOrElse("day", "\\N") //日期
    list += context.platform //平台
    list += network //网络
    list += mccmnc //运营商
    list += ZGMethod.ensureDBTextLength(256, context.ua) //用户代理
    list += website //来源网站
    list += current_url //当前url
    list += refererrer_url //来源url
    list += channel //渠道
    list += appversion //版本
    list += String.valueOf(iptransform.toLong(context.ip)) //用户ip的数字格式
    list += context.ip //ip str
    list += guojia //国家
    list += shengfeng //地区
    list += chengshi //城市
    list += operate //操作系统
    list += operatebrand //操作系统版本
    list += browser //浏览器
    list += browserbrand //浏览器版本
    list += source //广告来源
    list += medium //广告媒介
    list += campaign //广告名称
    list += utmcontent //广告内容
    list += term //广告关键词
    list += ZGMethod.ensureDBInt(content.getOrElse("$dru", 0), 0, 86400000) //持续时间
    list += utctime
    list += context.business //attr1
    list += ZGMethod.ensureDBTextLength(256, content.getOrElse("$wxeid", "\\N")) //触发环境 微信小程序appId
    list += ZGMethod.ensureDBTextLength(256, content.getOrElse("$env_attr3", "\\N"))
    list += "\\N" //attr4
    list += content.getOrElse("$zg_zgid", "\\N") + "_" + content.getOrElse("$zg_sid", "\\N") //zgid+sessionid
    list += getYW(time)
    //发kafka数据
    val dataArr = toKafkaJson.getJSONArray("data")
    var dataJson = new com.alibaba.fastjson.JSONObject()
    var colList = List("zg_id", "session_id", "uuid", "event_id", "begin_date", "begin_time_id", "device_id", "user_id", "event_name", "begin_day_id", "platform", "network", "mccmnc", "useragent", "website", "current_url", "referrer_url", "channel", "app_version", "ip", "ip_str", "country", "area", "city", "os", "ov", "bs", "bv", "utm_source", "utm_medium", "utm_campaign", "utm_content", "utm_term", "duration", "UTC_date", "attr1", "attr2", "attr3", "attr4", "attr5", "yw")
    val tuples: List[(String, Any)] = colList.zip(list)
    for (elem <- tuples) {
      if (!"\\N".equals(elem._2)) {
        dataJson.put(elem._1, elem._2)
      }
    }
    dataJson.put("table_name", "b_user_event_all_" + context.appid)
    dataArr.add(dataJson)
    toKafkaJson.put("data", dataArr);
    //毫秒级时间
    toKafkaJson.put("ct", Timestamp.valueOf(time).getTime)
    toKafkaJson.put("pt", System.currentTimeMillis())
    //写kudu数据
    Map("kudu_b_user_event_all-" + context.appid -> List(list.mkString("\t")))
  }

  def getUtmTrem(utmTerm: String, ref: String): String = {
    var term = utmTerm
    var paramMap = scala.collection.mutable.HashMap[String, String]()
    var keywords = ""
    if (StringUtils.isBlank(utmTerm) || utmTerm.equals("\\N")) {
      if (!ref.equals("\\N")) {
        paramMap = ZGMethod.parseUrl(ref)
        keywords = ZGMethod.getKeyWords(ref, paramMap)
        if ("".equals(keywords) || keywords == null) {
          keywords = "\\N"
        }
      } else {
        keywords = "\\N"
      }
      term = keywords
    }
    term
  }

  def getYW(dateTime: String): String = {
    val cal: Calendar = Calendar.getInstance();
    cal.setTime(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(dateTime));
    cal.add(Calendar.DAY_OF_MONTH, -1)
    new SimpleDateFormat("YYYYww").format(cal.getTime())
  }

}
