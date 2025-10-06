package com.zhugeio.etl.dwkudu.itemtransfer

import java.sql.Timestamp
import java.text.SimpleDateFormat
import java.util
import java.util.Calendar
import iptransform._
import com.zhugeio.etl.dwkudu.Config
import com.zhugeio.etl.dwkudu.cache.FrontCache
import com.zhugeio.etl.dwkudu.common.CollectionUtils
import com.zhugeio.etl.dwkudu.common.ZGMethod
import com.zhugeio.etl.dwkudu.common.ZGMethod._
import com.zhugeio.etl.dwkudu.dao.FrontDao
import com.zhugeio.etl.dwkudu.service.{DistributeService, ErrorDistributeService, MsgTransfer}
import com.zhugeio.etl.dwkudu.common.{CollectionUtils, ErrorMessageEnum, ToolUtil, ZGMethod}
import com.zhugeio.etl.dwkudu.db.Datasource
import com.zhugeio.tool.sdk.config.SdkConfig
import iptransform._
import org.apache.commons.lang.StringUtils
import org.apache.log4j.Logger
import org.json.JSONObject

import java.math.BigInteger
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import scala.collection.Map
import scala.collection.convert.decorateAsScala._
import scala.collection.mutable.{ArrayBuffer, HashMap}

/**
  * Created by ziwudeng on 12/21/16.
  */
object EventAttrTransfer extends Transfer {
  val logger = Logger.getLogger(this.getClass);
  val JS_SDK = 3
  val WXA_SDK = 4
  SdkConfig.init(Datasource.front, Config.getInt(Config.SDK_CONFIG_FLUSH))

  val eventAttrLengthLimit = Config.getInt(Config.EVENT_ATTR_LENGTH_LIMIT, 256);

  val eventAttrEidPartitionFalg = Config.getProp(Config.WITTE_EVENT_ATTR_EID_PARTITION, "true")

  override def transfer(context: TransferContext, item: JSONObject, eqidKeys: collection.Map[String, String], toKafkaJson: com.alibaba.fastjson.JSONObject): Map[String, Seq[String]] = {
    val result = new HashMap[String, ArrayBuffer[String]]()
    val base = item.getJSONObject("pr")

    var dt = item.get("dt");
    if ("vtl" == dt) {
      dt = base.getString("$event_dt")
    }
    var Property: List[String] = null
    dt match {
      case "evt" => Property = ZGMethod.getProperty(base);
      case "mkt" => Property = ZGMethod.getZGInnerProperty(base, SdkConfig.getMktAttrs.asScala.toSet);
      case "abp" => Property = ZGMethod.getZGInnerProperty(base, SdkConfig.getAbpAttrs.asScala.toSet);
      //case _ => return Map.empty;
      case _ => Property = List();
    }

    val content: Map[String, String] = ZGMethod.transformF(base)
    val eid = content.getOrElse("$zg_eid", "\\N")
    val zgid = content.getOrElse("$zg_zgid", "\\N")
    val did = content.getOrElse("$zg_did", "\\N")

    if (ZGMethod.isNullOrEmpty(zgid)) {
      logger.warn("=======> 入库核心字段$zg_zgid缺失" + "\n" + context.jo.toString)

      val errorCode = ErrorMessageEnum.ZG_ZGID_NONE.getErrorCode
      //入库核心字段$zg_zgid缺失
      val errorMsg = ErrorMessageEnum.ZG_ZGID_NONE.getErrorMessage
      ErrorDistributeService.distributeErrorMsg(errorCode, errorMsg, context, content)
      //调用发送数据到下游kafka的方法
      return Map.empty
    }
    if (ZGMethod.isNullOrEmpty(eid)) {
      logger.warn("=======> 入库核心字段$zg_eid缺失" + "\n" + context.jo.toString)

      val errorCode = ErrorMessageEnum.ZG_EID_NONE.getErrorCode
      // 入库核心字段$zg_eid缺失
      val errorMsg = ErrorMessageEnum.ZG_EID_NONE.getErrorMessage
      ErrorDistributeService.distributeErrorMsg(errorCode, errorMsg, context, content)
      return Map.empty
    }
    if (ZGMethod.isNullOrEmpty(did)) {
      logger.warn("=======> 入库核心字段$zg_did缺失" + "\n" + context.jo.toString)

      val errorCode = ErrorMessageEnum.ZG_DID_NONE.getErrorCode
      // 入库核心字段$zg_did缺失
      val errorMsg = ErrorMessageEnum.ZG_DID_NONE.getErrorMessage
      ErrorDistributeService.distributeErrorMsg(errorCode, errorMsg, context, content)
      //调用发送数据到下游kafka的方法
      return Map.empty
    }

    val realtime = ZGMethod.TimeStamp2Date(
      content.getOrElse("$ct", "\\N").toString,
      content.getOrElse("$tz", "\\N").toString)
    //    val utctime = ZGMethod.TimeStamp2UtcDate(
    //      content.getOrElse("$ct", "\\N").toString,
    //      content.getOrElse("$tz", "\\N").toString) //UTC时间
    var utctime = content.getOrElse("$tz", "\\N").toString

    if (realtime == "\\N" || utctime == "\\N") {
      logger.warn("=======> 入库核心字段$ct或$tz缺失" + "\n" + context.jo.toString)

      val errorCode = ErrorMessageEnum.CT_TZ_NONE.getErrorCode
      val errorMsg = ErrorMessageEnum.CT_TZ_NONE.getErrorMessage
      ErrorDistributeService.distributeErrorMsg(errorCode, errorMsg, context, content)
      //调用发送数据到下游kafka的方法
      return Map.empty
    }

    if (MsgTransfer.isExpireTime(context, realtime)) {
      logger.warn("=======> 事件时间不在配置时间区间内" + "\n" + context.jo.toString)

      val errorCode = ErrorMessageEnum.EVENT_TIME_EXCEEDS_RANGE.getErrorCode
      val errorMsg = ErrorMessageEnum.EVENT_TIME_EXCEEDS_RANGE.getErrorMessage
      ErrorDistributeService.distributeErrorMsg(errorCode, errorMsg, context, content)
      //调用发送数据到下游kafka的方法
      return Map.empty
    }
    utctime = String.valueOf(System.currentTimeMillis())

    CollectionUtils.mergeMap(result, Map("b_user_event_attr&" + context.appid + "_" + eid -> List()))

    val tmp = ZGMethod.getBeginDayTime(
      content.getOrElse("$ct", "\\N").toString,
      content.getOrElse("$tz", "\\N").toString)

    val ename = ZGMethod.ensureDBTextLength(256, content.getOrElse("$eid", "\\N"))
    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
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

    val term = ZGMethod.ensureDBTextLength(256, utm_term)
    val appversion = ZGMethod.ensureDBTextLength(256, content.getOrElse("$vn", "\\N"))
    val channel = ZGMethod.ensureDBTextLength(256, content.getOrElse("$cn", "\\N"))
    val mccmnc = ZGMethod.ensureDBIntLength(256, content.getOrElse("$cr", "\\N"))
    val network = ZGMethod.ensureNetwork(content.getOrElse("$net", "\\N"))
    /////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    val uid = content.getOrElse("$zg_uid", "\\N")
    val sid = content.getOrElse("$zg_sid", "\\N")
    val uuid = content.getOrElse("$uuid", "\\N")

    val daypart = tmp.getOrElse("day", "\\N")
    val millpart = tmp.getOrElse("hour", "00") + "0" + tmp.getOrElse("mill", "000")

    if (ZGMethod.isNullOrEmpty(tmp.getOrElse("hour", "\\N")) || ZGMethod.isNullOrEmpty(tmp.getOrElse("day", "\\N")) || ZGMethod.isNullOrEmpty(tmp.getOrElse("mill", "\\N"))) {
      logger.warn("=======> 入库核心字段$ct或$tz缺失" + "\n" + context.jo.toString)

      val errorCode = ErrorMessageEnum.CT_TZ_NONE.getErrorCode
      val errorMsg = ErrorMessageEnum.CT_TZ_NONE.getErrorMessage
      ErrorDistributeService.distributeErrorMsg(errorCode, errorMsg, context, content)
      return Map.empty
    }

    val arrList = new util.ArrayList[Object](242)
    arrList.add(content.getOrElse("$zg_zgid", "\\N")) //诸葛id
    arrList.add(content.getOrElse("$zg_sid", "\\N")) //会话id
    arrList.add(ZGMethod.ensureDBTextLength(256, content.getOrElse("$uuid", "\\N"))) //区分同一时刻触发同一事件
    arrList.add(content.getOrElse("$zg_eid", "\\N")) //事件id
    val dbtype = Config.getInt(Config.DBTYPE, 1)
    if (dbtype == 2) {
      arrList.add(tmp.getOrElse("day", "\\N")) //日期
      arrList.add(Timestamp.valueOf(realtime).getTime / 1000 + "")
      arrList.add(tmp.getOrElse("hour", "00") + "0" + tmp.getOrElse("mill", "000")) //组合时间
      arrList.add(content.getOrElse("$zg_did", "\\N")) //设备id
      arrList.add(content.getOrElse("$zg_uid", "\\N")) //注册用户id
      arrList.add(ZGMethod.ensureDBTextLength(256, ename)) //事件名
    } else {
      arrList.add(Timestamp.valueOf(realtime).getTime / 1000 + "")
      arrList.add(tmp.getOrElse("hour", "00") + "0" + tmp.getOrElse("mill", "000")) //组合时间
      arrList.add(content.getOrElse("$zg_did", "\\N")) //设备id
      arrList.add(content.getOrElse("$zg_uid", "\\N")) //注册用户id
      arrList.add(ZGMethod.ensureDBTextLength(256, ename)) //事件名
      arrList.add(tmp.getOrElse("day", "\\N")) //日期
    }
    arrList.add(context.platform) //平台
    arrList.add(network) //网络
    arrList.add(mccmnc) //运营商
    arrList.add(ZGMethod.ensureDBTextLength(256, context.ua)) //用户代理
    arrList.add(website) //来源网站
    arrList.add(current_url) //当前url
    arrList.add(refererrer_url) //来源url
    arrList.add(channel) //渠道
    arrList.add(appversion) //版本
    arrList.add(String.valueOf(iptransform.toLong(context.ip))) //用户ip的数字格式
    arrList.add(context.ip) //ip str
    arrList.add(guojia) //国家
    arrList.add(shengfeng) //地区
    arrList.add(chengshi) //城市
    arrList.add(operate) //操作系统
    arrList.add(operatebrand) //操作系统版本
    arrList.add(browser) //浏览器
    arrList.add(browserbrand) //浏览器版本
    arrList.add(source) //广告来源
    arrList.add(medium) //广告媒介
    arrList.add(campaign) //广告名称
    arrList.add(utmcontent) //广告内容
    arrList.add(term) //广告关键词
    arrList.add(ZGMethod.ensureDBInt(content.getOrElse("$dru", 0), 0, 86400000)) //持续时间
    arrList.add(utctime)
    arrList.add(context.business) //attr1
    arrList.add(ZGMethod.ensureDBTextLength(256, content.getOrElse("$wxeid", "\\N"))) //触发环境 微信小程序appId
    arrList.add(ZGMethod.ensureDBTextLength(256, content.getOrElse("$env_attr3", "\\N"))) //attr3
    arrList.add("\\N") //attr4
    arrList.add(content.getOrElse("$zg_zgid", "\\N") + "_" + content.getOrElse("$zg_sid", "\\N")) //zgid+session_id
    initArrayList(arrList)
    for (property <- Property) {
      val pid = content.getOrElse("$zg_epid#" + property, "\\N")
      if (pid != "\\N") {
        val pvalue = ZGMethod.ensureDBTextLength(eventAttrLengthLimit, content.getOrElse(property, "\\N"))
        val peptp = ZGMethod.ensureDBTextLength(256, content.getOrElse("$zg_eptp#" + property, "\\N"))
        val indexCN = getIndex(eid + "_" + pid)
        if (indexCN != -1000) {
          arrList.set(39 + indexCN, pvalue)
          arrList.set(139 + indexCN, peptp)
        }
      }
    }
    if ("true".equals(eventAttrEidPartitionFalg)) {
      arrList.set(240, content.getOrElse("$zg_eid", "\\N"))
    } else {
      arrList.set(240, "0")
    }
    arrList.set(241, getYW(realtime))
    val list = arrList.asScala
    //发kafka数据
    val dataArr = toKafkaJson.getJSONArray("data")
    val dataJson = new com.alibaba.fastjson.JSONObject()
    var colList = List("zg_id", "session_id", "uuid", "event_id", "begin_date", "begin_time_id", "device_id", "user_id", "event_name", "begin_day_id", "platform", "network", "mccmnc", "useragent", "website", "current_url", "referrer_url", "channel", "app_version", "ip", "ip_str", "country", "area", "city", "os", "ov", "bs", "bv", "utm_source", "utm_medium", "utm_campaign", "utm_content", "utm_term", "duration", "utc_date", "attr1", "attr2", "attr3", "attr4", "attr5", "cus1", "cus2", "cus3", "cus4", "cus5", "cus6", "cus7", "cus8", "cus9", "cus10", "cus11", "cus12", "cus13", "cus14", "cus15", "cus16", "cus17", "cus18", "cus19", "cus20", "cus21", "cus22", "cus23", "cus24", "cus25", "cus26", "cus27", "cus28", "cus29", "cus30", "cus31", "cus32", "cus33", "cus34", "cus35", "cus36", "cus37", "cus38", "cus39", "cus40", "cus41", "cus42", "cus43", "cus44", "cus45", "cus46", "cus47", "cus48", "cus49", "cus50", "cus51", "cus52", "cus53", "cus54", "cus55", "cus56", "cus57", "cus58", "cus59", "cus60", "cus61", "cus62", "cus63", "cus64", "cus65", "cus66", "cus67", "cus68", "cus69", "cus70", "cus71", "cus72", "cus73", "cus74", "cus75", "cus76", "cus77", "cus78", "cus79", "cus80", "cus81", "cus82", "cus83", "cus84", "cus85", "cus86", "cus87", "cus88", "cus89", "cus90", "cus91", "cus92", "cus93", "cus94", "cus95", "cus96", "cus97", "cus98", "cus99", "cus100", "type1", "type2", "type3", "type4", "type5", "type6", "type7", "type8", "type9", "type10", "type11", "type12", "type13", "type14", "type15", "type16", "type17", "type18", "type19", "type20", "type21", "type22", "type23", "type24", "type25", "type26", "type27", "type28", "type29", "type30", "type31", "type32", "type33", "type34", "type35", "type36", "type37", "type38", "type39", "type40", "type41", "type42", "type43", "type44", "type45", "type46", "type47", "type48", "type49", "type50", "type51", "type52", "type53", "type54", "type55", "type56", "type57", "type58", "type59", "type60", "type61", "type62", "type63", "type64", "type65", "type66", "type67", "type68", "type69", "type70", "type71", "type72", "type73", "type74", "type75", "type76", "type77", "type78", "type79", "type80", "type81", "type82", "type83", "type84", "type85", "type86", "type87", "type88", "type89", "type90", "type91", "type92", "type93", "type94", "type95", "type96", "type97", "type98", "type99", "type100", "eid", "yw");
    if (dbtype == 2) {
      colList = List("zg_id", "session_id", "uuid", "event_id", "begin_day_id", "begin_date", "begin_time_id", "device_id", "user_id", "event_name", "platform", "network", "mccmnc", "useragent", "website", "current_url", "referrer_url", "channel", "app_version", "ip", "ip_str", "country", "area", "city", "os", "ov", "bs", "bv", "utm_source", "utm_medium", "utm_campaign", "utm_content", "utm_term", "duration", "utc_date", "attr1", "attr2", "attr3", "attr4", "attr5", "cus1", "cus2", "cus3", "cus4", "cus5", "cus6", "cus7", "cus8", "cus9", "cus10", "cus11", "cus12", "cus13", "cus14", "cus15", "cus16", "cus17", "cus18", "cus19", "cus20", "cus21", "cus22", "cus23", "cus24", "cus25", "cus26", "cus27", "cus28", "cus29", "cus30", "cus31", "cus32", "cus33", "cus34", "cus35", "cus36", "cus37", "cus38", "cus39", "cus40", "cus41", "cus42", "cus43", "cus44", "cus45", "cus46", "cus47", "cus48", "cus49", "cus50", "cus51", "cus52", "cus53", "cus54", "cus55", "cus56", "cus57", "cus58", "cus59", "cus60", "cus61", "cus62", "cus63", "cus64", "cus65", "cus66", "cus67", "cus68", "cus69", "cus70", "cus71", "cus72", "cus73", "cus74", "cus75", "cus76", "cus77", "cus78", "cus79", "cus80", "cus81", "cus82", "cus83", "cus84", "cus85", "cus86", "cus87", "cus88", "cus89", "cus90", "cus91", "cus92", "cus93", "cus94", "cus95", "cus96", "cus97", "cus98", "cus99", "cus100", "type1", "type2", "type3", "type4", "type5", "type6", "type7", "type8", "type9", "type10", "type11", "type12", "type13", "type14", "type15", "type16", "type17", "type18", "type19", "type20", "type21", "type22", "type23", "type24", "type25", "type26", "type27", "type28", "type29", "type30", "type31", "type32", "type33", "type34", "type35", "type36", "type37", "type38", "type39", "type40", "type41", "type42", "type43", "type44", "type45", "type46", "type47", "type48", "type49", "type50", "type51", "type52", "type53", "type54", "type55", "type56", "type57", "type58", "type59", "type60", "type61", "type62", "type63", "type64", "type65", "type66", "type67", "type68", "type69", "type70", "type71", "type72", "type73", "type74", "type75", "type76", "type77", "type78", "type79", "type80", "type81", "type82", "type83", "type84", "type85", "type86", "type87", "type88", "type89", "type90", "type91", "type92", "type93", "type94", "type95", "type96", "type97", "type98", "type99", "type100", "eid", "yw")
    }
    val tuples: List[(String, Any)] = colList.zip(list)
    for (elem <- tuples) {
      if (!"\\N".equals(elem._2)) {
        dataJson.put(elem._1, elem._2)
      }
    }
    dataJson.put("table_name", "b_user_event_attr_" + context.appid)
    dataArr.add(dataJson)
    toKafkaJson.put("data", dataArr);
    //毫秒级时间
    toKafkaJson.put("ct", Timestamp.valueOf(realtime).getTime)
    toKafkaJson.put("pt", System.currentTimeMillis())
    //写kudu数据
    if (dbtype == 2) {
      CollectionUtils.mergeMap(result, Map("b_user_event_attr&" + context.appid -> List(list.mkString("\t"))))
    } else {
      CollectionUtils.mergeMap(result, Map("kudu_b_user_event_attr&" + context.appid + "_" + eid -> List(list.mkString("\t"))))
    }
    result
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

  def initArrayList(arrList: util.ArrayList[Object]): Unit = {
    for (i <- 40 to 241) {
      arrList.add(i, "\\N")
    }
  }

  def getIndex(key: String): Int = {
    try {
      val cusIndex = FrontCache.eventAttrColumnMap.get(key).get.substring(3).toInt
      if (cusIndex < 1 || cusIndex > 100) {
        return -1000
        //throw new RuntimeException("the index of cusXX is OutOfBound,please check Front table:event_attr.column_name")
      }
      cusIndex
    } catch {
      case e: Exception => return -1000;
    }

  }

  def getYW(dateTime: String): String = {
    // 2024-09-06
    // yw 采用统一java方式生成，不区分dbtype
    val cal: Calendar = Calendar.getInstance();
    cal.setTime(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(dateTime));
    cal.add(Calendar.DAY_OF_MONTH, -1)
    new SimpleDateFormat("YYYYww").format(cal.getTime())


    // 2024-09-06
    // 如下逻辑废弃
    /*
    val dbtype = Config.getInt(Config.DBTYPE, 1)
    if (dbtype == 2) {
      val cal: Calendar = Calendar.getInstance();
      cal.setTime(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(dateTime));
      val day: Int = Integer.parseInt(new SimpleDateFormat("yyyyMMdd").format(cal.getTime()))
      var yw = 0
      if (FrontCache.yearweek.contains(day)) {
        yw = FrontCache.yearweek(day)
      } else {
        yw = FrontDao.getYwByDay(day)
        FrontCache.yearweek.put(day, yw)
        FrontDao.setYwByDay(day, yw)
      }
      yw.toString
    } else {
      val cal: Calendar = Calendar.getInstance();
      cal.setTime(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(dateTime));
      cal.add(Calendar.DAY_OF_MONTH, -1)
      new SimpleDateFormat("YYYYww").format(cal.getTime())
    }
     */
  }

  def getMD5Str(str: String): String = {
    val md5 = MessageDigest.getInstance("MD5")
    val bytes = str.getBytes(StandardCharsets.UTF_8)
    md5.update(bytes, 0, bytes.length)
    return new BigInteger(1, md5.digest()).toString(16).toLowerCase()
  }
}
