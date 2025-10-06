package com.zhugeio.etl.dwkudu.common

import org.apache.commons.lang.StringUtils
import org.json.JSONObject

import java.io.{File, FileInputStream}
import java.math.BigDecimal
import java.net.{URI, URLDecoder}
import java.text.SimpleDateFormat
import java.util.regex.Pattern
import java.util.{Date, HashMap, Properties}
import scala.util.control.Breaks.{break, breakable}


/**
  * Created by qizhuchuanghongdeng on 16/10/24.
  */

object ZGMethod {

  val WWW_BAIDU_COM = ".baidu.com"

  val WWW_SOGOU_COM = ".sogou.com"

  val CN_BING_COM = ".bing.com"

  val WWW_SO_COM = ".so.com"

  val WWW_GOOGLE_COM = ".google.com"

  val WWW_GOOGLE_CO = ".google.co"

  val M_SM_CN = "m.sm.cn"

  val NORMAL_DATE_LENGTH = "yyyy-MM-dd HH:mm:ss".length

  val defaultTimeZone = 28800000L;

  def manOf[T: Manifest](t: T): Manifest[T] = manifest[T]

  def ensureNetwork(o: Any): java.lang.String = {

    if (o.toString.equals("-1")) {
      return "\\N"
    }

    ensureDBInt(o)
  }

  def getZGInnerProperty(jsonstring: JSONObject, attrs: Set[String]): List[String] = {

    var container: List[String] = List()
    val keys = jsonstring.keys()

    while (keys.hasNext) {

      val tmp = keys.next()

      if (tmp.startsWith("$") && attrs.contains(tmp.substring(1))) {
        container = container.::(tmp.toString)
      } else if (tmp.startsWith("_")) {
        container = container.::(tmp.toString)
      }
    }

    return container
  }

  def ensureDBInt(o: Any): java.lang.String = {
    if (o == null) {
      return "\\N"
    }
    try {
      val str = String.valueOf(o);
      val decimal = new BigDecimal(str);
      return String.valueOf(decimal.intValue())
    } catch {
      case e: Exception => return "\\N"
    }
  }

  def ensureDBInt(o: Any, begin: Int, end: Int): java.lang.String = {
    if (o == null) {
      return "\\N"
    }
    try {
      val str = String.valueOf(o);
      val decimal = new BigDecimal(str);
      val intValue = decimal.intValue()
      if (intValue >= begin && intValue <= end) {
        return String.valueOf(intValue)
      } else {
        return "\\N"
      }
    } catch {
      case e: Exception => return "\\N"
    }
  }

  def ensureDBLong(o: Any, begin: Long, end: Long): java.lang.String = {
    if (o == null) {
      return "\\N"
    }
    try {
      val str = String.valueOf(o);
      val decimal = new BigDecimal(str);
      val intValue = decimal.longValue()
      if (intValue >= begin && intValue <= end) {
        return String.valueOf(intValue)
      } else {
        return "\\N"
      }
    } catch {
      case e: Exception => return "\\N"
    }
  }

  def getIntversion(o: Any): java.lang.String = {
    if (o == null) {
      return "\\N"
    }


    val str = String.valueOf(o).trim;
    val regex = "^([0-9]+)\\.*";
    val pattern = Pattern.compile(regex);
    val matcher = pattern.matcher(str)
    if (matcher.find()) {
      return matcher.group(1)
    } else {
      return "\\N"
    }
  }

  def ensureDBIntLength(len: Int, o: Any): java.lang.String = {

    if (o == null) {
      return "\\N"
    }

    if (o.equals("null")) {
      return "\\N"
    }

    if (o.equals("(null)(null)") || o.equals("")) {
      return "\\N"
    }

    val s = o.toString
    if (s.length > 6) {
      return "\\N"
    }

    val pattern = Pattern.compile("[0-9]*")
    if (!pattern.matcher(s).matches()) {
      return "\\N"
    }

    return s
  }

  def checkNum(o: Any): Boolean = {
    val content = o.toString
    val pattern = Pattern.compile("[0-9]*")
    val isNum = pattern.matcher(content)
    if (!isNum.matches()) {
      return false
    } else {
      return true
    }
  }

  /*  def updateIP(day: String): Unit = {

      val now: Date = new Date()
      val dateFormat: SimpleDateFormat = new SimpleDateFormat("yyyyMMdd")
      val current = dateFormat.format(now)
      if (!day.equals(current)) {
        IP.load(ipFile)
      }
    }*/

  def updateDay(day: String): java.lang.String = {
    val now: Date = new Date()
    val dateFormat: SimpleDateFormat = new SimpleDateFormat("yyyyMMdd")
    val current = dateFormat.format(now)
    if (!day.equals(current)) {
      return current
    }
    return day
  }

  def updatePartitionInformation(): java.util.HashMap[String, String] = {
    val map = new HashMap[String, String]
    val properties = new Properties()
    properties.load(new FileInputStream("/mnt2/hadoop/partitioninformation.txt"))
    val en = properties.keys()
    while (en.hasMoreElements) {
      val key = en.nextElement()
      map.put(key.toString, properties.getProperty(key.toString))
    }

    return map
  }

  def ensureIPTextLength(len: Int, o: Any): java.lang.String = {

    if (o == null) {
      return "\\N"
    }

    if (o.equals("null")) {
      return "\\N"
    }

    var s = o.toString()

    if (s.length() == 0) {
      return "\\N"
    }

    if (s.split("\\.").length != 4) {
      return "\\N"
    }

    if (s != null && s != "\\N") {
      s = s.replaceAll("\t|\n|\r|\"|\\\\|\u0000", " ").trim
      if (s.length > len) {
        return s.substring(0, len)
      }
    }

    return s
  }

  def ensureIPValid(o: Any): java.lang.String = {

    val ip = o.toString()

    if (!ip.contains(".") && !ip.contains(":")) return "0.0.0.0"

    if (ip.contains(".")) {
      if (ip.endsWith(".")) return "0.0.0.0"
      val arr = ip.split("\\.")
      if (arr.length != 4) return "0.0.0.0"
      for (i <- 0 until 4) {
        if (arr(i).length == 0 || arr(i).length > 3) return "0.0.0.0"
        for (j <- 0 until arr(i).length) {
          breakable {
            if (arr(i).charAt(j) >= '0' && arr(i).charAt(j) <= '9'){
              break()
            }
            return "0.0.0.0"
          }
        }
        if (Integer.valueOf(arr(i)) > 255 || (arr(i).length >= 2 && String.valueOf(arr(i)).startsWith("0"))) return "0.0.0.0"
      }
      return ip
    }

    if (ip.contains(":")) {
      if (ip.endsWith(":") && !ip.endsWith("::")) return "0.0.0.0"
      if (ip.indexOf("::") != -1 && ip.indexOf("::", ip.indexOf("::") + 2) != -1) return "0.0.0.0"
      if (ip.contains("::")) {
        val arr = ip.split(":")
        if (arr.length > 7 || arr.length < 1) return "0.0.0.0"
        for (i <- 0 until arr.length) {
          breakable {
            if (arr(i) == ""){
              break()
            }
            if (arr(i).length > 4) return "0.0.0.0"
            try {
              val num = Integer.parseInt(arr(i), 16)
            } catch {
              case e: NumberFormatException =>
                return "0.0.0.0"
            }
          }
        }
        return ip
      }
      if (!ip.contains("::")) {
        val arr = ip.split(":")
        if (arr.length != 8) return "0.0.0.0"
        for (i <- 0 until arr.length) {
          if (arr(i).length > 4) return "0.0.0.0"
          try {
            val num = Integer.parseInt(arr(i), 16)
          } catch {
            case e: NumberFormatException =>
              return "0.0.0.0"
          }
        }
        return ip
      }
    }
    return "0.0.0.0"
  }

  def ensureDBTextLength(len: Int, o: Any): java.lang.String = {

    if (o == null) {
      return "\\N"
    }

    if (o.equals("null")) {
      return "\\N"
    }

    if (o.equals("(null)(null)") || o.equals("")) {
      return "\\N"
    }

    var s = o.toString()
    if (s.length() == 0) {
      return "\\N"
    }

    if (s != null && s != "\\N") {
      s = s.replaceAll("\t|\n|\r|\"|\\\\|\u0000", " ").trim
      if (s.length > len) {
        return s.substring(0, len)
      }
    }

    return s
  }

  def parseRS(resolution: String): Array[String] = {

    val rscontainer: Array[String] = new Array[String](2)

    if (resolution == "\\N" || resolution == "") {

      rscontainer(0) = "\\N"
      rscontainer(1) = "\\N"

      return rscontainer
    }

    val pattern = "[^0-9]".r
    val resolutioncontainer = pattern.split(resolution)

    if (resolutioncontainer.length != 2) {
      return Array[String]("\\N", "\\N")
    } else {
      rscontainer(0) = resolutioncontainer(0)
      rscontainer(1) = resolutioncontainer(1)
    }
    return rscontainer
  }

  def getUt(ct: java.lang.Long, tz: java.lang.Integer): String = {
    try {
      val cal = java.util.Calendar.getInstance();
      cal.setTimeInMillis(ct);
      val result = DateUtil.format("yyyy-MM-dd HH:mm:ss", cal.getTime());
      if (result.length > NORMAL_DATE_LENGTH) {
        return "\\N"
      } else {
        return result
      }
    } catch {
      case e: Exception => {
        return "\\N"
      }
    }
  }

  def getDate(ct: java.lang.Long, tz: java.lang.Integer): Date = {
    val cal = java.util.Calendar.getInstance();
    cal.setTimeInMillis(ct);
    cal.getTime
  }

  def TimeStamp2Date(timestampString: String, timezone: String): java.lang.String = {

    if (timestampString == "\\N" || timezone == "\\N") {
      return "\\N"
    }

    try {

      if (timezone.toLong > 48 * 3600 * 1000 || timezone.toLong < -48 * 3600 * 1000) {
        return "\\N"
      }

      val ct = timestampString.toLong
      val tz = timezone.toInt

      return getUt(ct, tz)

    } catch {
      case e: Exception => {
        return "\\N"
      }
    }
  }

  def TimeStamp2UtcDate(timestampString: String, timezone: String): java.lang.String = {
    if (timestampString == "\\N" || timezone == "\\N") {
      return "\\N"
    }

    try {
      if (timezone.toLong > 48 * 3600 * 1000 || timezone.toLong < -48 * 3600 * 1000) {
        return "\\N"
      }
      val ct = timestampString.toLong
      val tz = timezone.toInt
      val cal = java.util.Calendar.getInstance();
      cal.setTimeInMillis(ct - tz);
      val result = DateUtil.format("yyyy-MM-dd HH:mm:ss", cal.getTime());
      if (result.length > NORMAL_DATE_LENGTH) {
        return "\\N"
      } else {
        return result
      }
    } catch {
      case e: Exception => {
        return "\\N"
      }
    }

  }


  def getDay: String = {

    val now: Date = new Date()
    val dateFormat: SimpleDateFormat = new SimpleDateFormat("yyyyMMdd")
    val day = dateFormat.format(now)

    return day
  }

  def getHour: String = {

    val now: Date = new Date()
    val dateFormat: SimpleDateFormat = new SimpleDateFormat("HH")
    val hour = dateFormat.format(now)

    return hour
  }

  def getMinute: String = {

    val now: Date = new Date()
    val dateFormat: SimpleDateFormat = new SimpleDateFormat("mm")
    val minute = dateFormat.format(now)

    return minute
  }

  def getProperty(jsonstring: JSONObject): List[String] = {

    var container: List[String] = List()
    val keys = jsonstring.keys()

    while (keys.hasNext) {

      val tmp = keys.next()

      if (tmp.startsWith("_")) {
        container = container.::(tmp.toString)
      }
    }

    return container
  }

  def getBeginDayTime(timestampString: String, timezone: String): Map[String, String] = {

    var container: Map[String, String] = Map()

    if (timestampString == "\\N" || timezone == "\\N") {
      return container
    }
    try {
      if (timezone.toLong > 48 * 3600 * 1000 || timezone.toLong < -48 * 3600 * 1000) {
        return container
      }
      val ct = timestampString.toLong
      val tz = timezone.toInt

      val date = getDate(ct, tz)
      val Array(day, hour, mill) = DateUtil.format("yyyyMMdd-HH-SSS", date).split("-")
      container += ("hour" -> hour)
      container += ("mill" -> mill)
      container += ("day" -> day)
      return container
    } catch {
      case e: Exception => {
        return container;
      }
    }
  }

  def transformF(content: JSONObject): Map[String, String] = {

    var container: Map[String, String] = Map()

    val keys = content.keys()

    while (keys.hasNext) {
      val key = keys.next().toString
      container += (key -> content.get(key).toString())
    }

    return container
  }

  def makeDirs(filePath: String): Unit = {

    val folder = new File(filePath)

    if (!folder.exists()) {
      folder.mkdirs()
    }
  }

  //解析url
  def parseUrl(ref: String): scala.collection.mutable.HashMap[String, String] = {

    val map = scala.collection.mutable.HashMap[String, String]()
    try {
      val url = new URI(ref)
      val query = url.getQuery
      if (StringUtils.isNotBlank(query)) {
        val urlParams = query.split("&")
        urlParams.foreach(param => {
          val keyWords = param.split("=")
          if (keyWords.length == 2) {
            map.put(keyWords.apply(0), keyWords.apply(1))
          }
        })
      } else {
        map
      }
      map
    } catch {
      case e: Exception => map;
    }


  }

  //得到ref中的关键字
  def getKeyWords(ref: String, map: scala.collection.mutable.HashMap[String, String]): String = {
    try {
      val url = new URI(ref)
      val host = url.getHost
      var keyWords = ""
      map.foreach(m => {
        val (key, values) = m
        if (host.endsWith(WWW_SOGOU_COM)) {
          if (key.equals("query")) {
            keyWords = URLDecoder.decode(values, "UTF-8")
          }
        } else if (host.endsWith(CN_BING_COM) || host.endsWith(WWW_SO_COM) || host.contains(M_SM_CN) || host.contains(WWW_GOOGLE_COM) || host.contains(WWW_GOOGLE_CO)) {
          if (key.equals("q")) {
            keyWords = URLDecoder.decode(values, "UTF-8")
          }
        }
      })
      keyWords
    } catch {
      case e: Exception => "\\N"
    }
  }


  def isNullOrEmpty(str: String): Boolean = {

    if (str == null || str.trim.length == 0 || str == "\\N") {
      return true
    } else {
      return false
    }
  }

  def getHost(ref: String): String = {
    var host = ""
    try {
      val url = new URI(ref)
      host = url.getHost
    } catch {
      case e: Exception => "\\N"
    }
    host
  }

  def checkOpenType(utmType: String): String = {
    var openType = ""
    if (utmType != "\\N" && !utmType.equals("")) {
      val utmTypeInt = utmType.toInt
      if (utmTypeInt.toInt == 0) {
        openType = "DeepShare唤醒打开"
      } else if (utmTypeInt.toInt == 1) {
        openType = "DeepShare下载打开"
      } else if (utmTypeInt.toInt == 2) {
        openType = "直接打开"
      } else if (utmTypeInt.toInt == 3) {
        openType = "首次打开"
      }
    } else {
      openType = "\\N"
    }
    openType
  }

}
