package com.zhugeio.etl.dwkudu.service

import com.zhugeio.etl.dwkudu.cache.FrontCache.{businessMap, cidByAidMap}

import java.net.InetAddress
import java.sql.Timestamp
import java.text.SimpleDateFormat
import java.time.{LocalDate, LocalDateTime}
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit
import java.util
import java.util.Calendar
import java.util.concurrent.ConcurrentHashMap

import com.zhugeio.etl.dwkudu.ip.{AWReader, IP}
import com.zhugeio.tool.commons.JsonUtil
import com.zhugeio.etl.dwkudu.{Config, ZGMessage}
import com.zhugeio.etl.dwkudu.common.{CollectionUtils, ZGMethod}
import com.zhugeio.etl.dwkudu.itemtransfer._
import org.apache.log4j.Logger
import org.json.JSONObject
import useragentanalysis.UserAgent

import scala.collection.mutable.{ArrayBuffer, HashMap, ListBuffer}
import scala.collection.convert.decorateAsScala._

/**
  * Created by ziwudeng on 1/5/17.
  */
object MsgTransfer {

  @volatile
  var eventAttrTimeMap = new ConcurrentHashMap[String, Long]().asScala

  val logger = Logger.getLogger(this.getClass);
  //val timePoint = System.currentTimeMillis()
  //var beginTimeInMills: Long = 0L
  //var endTimeInMills: Long = 0L

  val blackApps = getBlackApps();
  val writeEventAllFlag = Config.getProp(Config.WITTE_EVENT_ALL_FLAG, "true");

  def getBlackApps(): Set[String] = {
    val appsString = Config.getProp(Config.BLACK_APPIDS, "-1");
    val appIds = appsString.split(",")
    appIds.toSet
  }

  //init()

  //def init(): Unit = {
  //  var cal: Calendar = java.util.Calendar.getInstance()
  //  val timeFormatBegin: SimpleDateFormat = new SimpleDateFormat("yyyy-MM-dd 00:00:00.000")
  //  val timeFormatEnd: SimpleDateFormat = new SimpleDateFormat("yyyy-MM-dd 23:59:59.999")
  //  cal.setTimeInMillis(timePoint)
  //  cal.add(Calendar.DATE, Config.getInt(Config.ADD_TIME))
  //  val endStr = timeFormatEnd.format(cal.getTimeInMillis)
  //  endTimeInMills = Timestamp.valueOf(endStr).getTime
  //  cal.add(Calendar.DATE, -(Config.getInt(Config.ADD_TIME) + Config.getInt(Config.SUB_TIME)))
  //  val beginStr = timeFormatBegin.format(cal.getTimeInMillis)
  //  beginTimeInMills = Timestamp.valueOf(beginStr).getTime
  //}

  def transfer(msgs: ListBuffer[ZGMessage], eqidKeys: collection.Map[String, String]): collection.Map[String, collection.Seq[String]] = {
    val result = new HashMap[String, ArrayBuffer[String]]()
    val mapCnt = new util.HashMap[String, java.lang.Long]();
    val mapTime = new util.HashMap[String, java.lang.Long]();


    for (msg <- msgs) {
      if (msg.result != -1) {
        val context = prepareContext(msg)
        if (!blackApps.contains(String.valueOf(context.appid))) {
          var toKafkaJson = new com.alibaba.fastjson.JSONObject()
          toKafkaJson.put("app_id", context.appid)
          var jsonArr = new com.alibaba.fastjson.JSONArray()
          toKafkaJson.put("data", jsonArr)
          val ja = context.jo.getJSONArray("data")
          for (i <- 0 until ja.length()) {
            val item = ja.getJSONObject(i)
            val dt = item.get("dt")
            val beginMills = System.currentTimeMillis();
            dt match {
              case "usr" =>
                CollectionUtils.mergeMap(result, UserPropertyTransfer.transfer(context, item, null, toKafkaJson));
              case "pl" =>
                CollectionUtils.mergeMap(result, DeviceTransfer.transfer(context, item, null, toKafkaJson));
              case "evt" =>
                if ("true".equals(writeEventAllFlag)) {
                  CollectionUtils.mergeMap(result, EventAllTransfer.transfer(context, item, eqidKeys, toKafkaJson));
                }
                CollectionUtils.mergeMap(result, EventAttrTransfer.transfer(context, item, eqidKeys, toKafkaJson));
              case "vtl" =>
                if ("true".equals(writeEventAllFlag)) {
                  CollectionUtils.mergeMap(result, EventAllTransfer.transfer(context, item, eqidKeys, toKafkaJson));
                }
                CollectionUtils.mergeMap(result, EventAttrTransfer.transfer(context, item, eqidKeys, toKafkaJson));
              case "mkt" =>
                if ("true".equals(writeEventAllFlag)) {
                  CollectionUtils.mergeMap(result, EventAllTransfer.transfer(context, item, eqidKeys, toKafkaJson));
                }
                CollectionUtils.mergeMap(result, EventAttrTransfer.transfer(context, item, eqidKeys, toKafkaJson));
              case "ss" =>
                if ("true".equals(writeEventAllFlag)) {
                  CollectionUtils.mergeMap(result, EventAllTransfer.transfer(context, item, eqidKeys, toKafkaJson));
                }
                CollectionUtils.mergeMap(result, EventAttrTransfer.transfer(context, item, eqidKeys, toKafkaJson));
              case "se" =>
                if ("true".equals(writeEventAllFlag)) {
                  CollectionUtils.mergeMap(result, EventAllTransfer.transfer(context, item, eqidKeys, toKafkaJson));
                }
                CollectionUtils.mergeMap(result, EventAttrTransfer.transfer(context, item, eqidKeys, toKafkaJson));
              case "zgid" =>
                CollectionUtils.mergeMap(result, UserTransfer.transfer(context, item, null, toKafkaJson))
              case "abp" =>
                if ("true".equals(writeEventAllFlag)) {
                  CollectionUtils.mergeMap(result, EventAllTransfer.transfer(context, item, eqidKeys, toKafkaJson));
                }
                CollectionUtils.mergeMap(result, EventAttrTransfer.transfer(context, item, eqidKeys, toKafkaJson));
              case _ => ;
              //case _ => logger.error("wrong dt:"+msg.rawData)
            }
            val lastMills = System.currentTimeMillis() - beginMills;
            if (!mapCnt.containsKey(dt)) {
              mapCnt.put(String.valueOf(dt), 0L);
            }
            if (!mapTime.containsKey(dt)) {
              mapTime.put(String.valueOf(dt), 0L);
            }
            mapTime.put(String.valueOf(dt), mapTime.get(String.valueOf(dt)) + lastMills)
            mapCnt.put(String.valueOf(dt), mapCnt.get(String.valueOf(dt)) + 1)
          }
          //发kafka 后期应修改为侧输出流
          if ("true".equalsIgnoreCase(Config.getProp(Config.KAFKA_SEND_OPEN))) {
            if (toKafkaJson.getJSONArray("data").size() > 0) {
              DistributeService.distribute(toKafkaJson)
            }
          }
        }
      }
    }

    val iterator = mapCnt.entrySet().iterator()
    val str = new StringBuilder();
    while (iterator.hasNext) {
      val entry = iterator.next();
      str.append("type:" + entry.getKey + ",cnt:" + entry.getValue + ",mills:" + mapTime.get(entry.getKey) + ",avg:" + (mapTime.get(entry.getKey) * 1000 / entry.getValue) + "\n")
    }
    logger.info(str.toString())
    result
  }


  def prepareContext(msg: ZGMessage): TransferContext = {
    val jo = new JSONObject(JsonUtil.toJson(msg.data))
    val appid = jo.getInt("app_id")
    val platform = jo.getInt("plat")
    val ua = jo.getString("ua")

    var ip = ZGMethod.ensureIPValid(jo.getString("ip"))
    var ipResult: Array[String] = null
    if (!MainService.isTest) {
      try {
        if (Config.getProp(Config.FLAG_HA).trim.equals("true")) {
          val address = InetAddress.getByName(ip)
          ipResult = AWReader.get(address)
        } else {
          ipResult = IP.find(ip)
        }
      } catch {
        case e: Exception => {
          ip = "0.0.0.0"
          val address = InetAddress.getByName(ip)
          ipResult = AWReader.get(address)
          logger.error("error ip format/value :" + msg.rawData)
        }
      }
    }
    //    ipResult = Array("", "", "")


    val ur = UserAgent.parseUserAgentString(ua)

    var business = "\\N"
    if (jo.has("business")) {
      val cid = cidByAidMap(appid)
      business = jo.getString("business")
      if (!businessMap.contains(cid + "_" + business)) {
        business = "\\N"
      }
    }

    val context = new TransferContext
    context.jo = jo;
    context.appid = appid
    context.platform = platform
    context.ua = ua
    context.ip = ip
    context.ipResult = ipResult
    context.ur = ur
    context.did = jo.getJSONObject("usr").getString("did")
    context.business = business
    context
  }

  //def isExpireTime(context: TransferContext, timestampStr: String): Boolean = {
  //  val sdkStr = context.jo.get("sdk")
  //  val ctTime = Timestamp.valueOf(timestampStr).getTime
  //  if (((ctTime < beginTimeInMills) || (ctTime > endTimeInMills)) && (!sdkStr.equals("zg_server")) && (!sdkStr.equals("zg-cdp"))) {
  //    true
  //  } else {
  //    false
  //  }
  //}
  def isExpireTime(context: TransferContext, timestampStr: String): Boolean = {
    val sdkStr = context.jo.get("sdk")
    val ctTime = Timestamp.valueOf(timestampStr).getTime

    var timePoint = LocalDateTime.now
    var beginTimeInMills: Long = 0L
    var endTimeInMills: Long = 0L
    val timeFormat: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd")
    val currentDateStr = timeFormat.format(timePoint)

    if(eventAttrTimeMap.contains(currentDateStr)){
      beginTimeInMills = eventAttrTimeMap.get("beginTimeInMills").get
      endTimeInMills = eventAttrTimeMap.get("endTimeInMills").get
    }else{
      eventAttrTimeMap = new ConcurrentHashMap[String, Long]().asScala

      val timeFormatBegin: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd 00:00:00.000")
      val timeFormatEnd: DateTimeFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd 23:59:59.999")

      timePoint = timePoint.plus(Config.getInt(Config.ADD_TIME), ChronoUnit.DAYS)
      val endStr = timeFormatEnd.format(timePoint)
      endTimeInMills = Timestamp.valueOf(endStr).getTime

      timePoint = timePoint.minus((Config.getInt(Config.ADD_TIME) + Config.getInt(Config.SUB_TIME)), ChronoUnit.DAYS)
      val beginStr = timeFormatBegin.format(timePoint)
      beginTimeInMills = Timestamp.valueOf(beginStr).getTime

      eventAttrTimeMap.put(currentDateStr, 0l)
      eventAttrTimeMap.put("beginTimeInMills", beginTimeInMills)
      eventAttrTimeMap.put("endTimeInMills", endTimeInMills)
    }

    if (((ctTime < beginTimeInMills) || (ctTime > endTimeInMills)) && (!sdkStr.equals("zg_server")) && (!sdkStr.equals("zg-cdp"))) {
      true
    } else {
      false
    }
  }

}
