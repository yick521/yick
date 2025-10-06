package com.zhugeio.etl.dwkudu.service


import java.net.URLDecoder
import java.util

import com.zhugeio.etl.dwkudu.common.ZGMethod
import com.zhugeio.etl.dwkudu.redis.RedisClient
import com.zhugeio.etl.dwkudu.{Config, ZGMessage}
import org.apache.commons.lang.StringUtils
import org.json.JSONObject
import redis.clients.jedis.Response

import scala.collection.convert.decorateAsScala._
import scala.collection.mutable
import scala.collection.mutable.ListBuffer

object MsgParseService {

  val WWW_BAIDU_COM = ".baidu.com"
  val WHITE_APPIDS = Config.getProp(Config.WHITE_APPID)
  val dts = Array("evt", "ss", "se", "abp")

  def parse(msgs: ListBuffer[ZGMessage]): mutable.Map[String, String] = {
    val appids = WHITE_APPIDS.split(",").toSet
    val eqidKeyMaps = new mutable.HashMap[String, String]()
    val eqids = new mutable.HashSet[String]()
    if (appids.isEmpty) {
      return eqidKeyMaps.empty
    }

    msgs.foreach(msg => {
      if (appids.contains(msg.appId.toString)) {
        val iterator = msg.data.get("data").asInstanceOf[java.util.List[java.util.Map[String, AnyVal]]].iterator()
        val dataItemIterator = msg.data.get("data").asInstanceOf[java.util.List[java.util.Map[String, java.lang.Object]]].iterator()
        while (dataItemIterator.hasNext) {
          val dataItem = dataItemIterator.next()
          val dt = String.valueOf(dataItem.get("dt"));
          if (dts.toSet.contains(dt)) {
            val pr = dataItem.get("pr").asInstanceOf[java.util.Map[String, java.lang.Object]]
            val utmTerm = pr.asScala.getOrElse("$utm_term", "\\N").toString
            if (!StringUtils.isNotBlank(utmTerm.toString) || utmTerm != "\\N") {
              ;
            } else {
              val refererrerUrl = ZGMethod.ensureDBTextLength(256, pr.asScala.getOrElse("$ref", "\\N"))
              val refMap = ZGMethod.parseUrl(refererrerUrl)
              val host = ZGMethod.getHost(refererrerUrl)
              if (host.endsWith(WWW_BAIDU_COM)) {
                if (refMap.contains("eqid")) {
                  val eqid = refMap.getOrElse("eqid", "\\N")
                  if (eqid.trim.nonEmpty && eqid.trim.length >= 32) {
                    pr.put("$eqid", eqid)
                    eqids.add(eqid)
                  }
                }
              }
            }

          }
        }
      }
    })
    val cacheNoKeyWordEqids = new mutable.HashSet[String]()
    if (eqids.isEmpty) {
      return eqidKeyMaps.empty
    } else {
      RedisClient.doInJedis(redis => {
        val eqidKeys = new util.HashMap[String, Response[String]]()
        val pipe = redis.pipelined()
        eqids.foreach(eqid => {
          eqidKeys.put(eqid, pipe.get(eqid))
        })
        pipe.sync()
        if (!eqidKeys.isEmpty) {
          eqidKeys.asScala.foreach(ek => {
            if (ek._2.get() != null) {
              //在缓存中有keyword的直接放到map中
              val keyword = ek._2.get()
              eqidKeyMaps.put(ek._1, keyword)
            } else {
              //没有keyword的进行百度解析
              cacheNoKeyWordEqids.add(ek._1)
            }
          })
        }

        null
      })
    }

    //没有在redis缓存中的keyword进行用百度的api进行解析
    if (cacheNoKeyWordEqids.isEmpty) {
      ;
    } else {
      val listResults = BaiBuKeyWordService.getListResult(cacheNoKeyWordEqids)
      if (listResults.nonEmpty) {
        listResults.foreach(listResult => {
          val eqidKeys = ZGMethod.transformF(new JSONObject(listResult))
          val eqid = eqidKeys.getOrElse("eqid", "\\N")
          val key = eqidKeys.getOrElse("wd", "\\N")
          if (!key.trim.equals("") && key != "\\N") {
            val wd = URLDecoder.decode(key, "UTF-8")
            eqidKeyMaps.put(eqid, wd)
          }
        })
      }
    }
    if (eqidKeyMaps.isEmpty) {
      return eqidKeyMaps.empty
    } else {
      RedisClient.doInJedis(redis => {
        val pip = redis.pipelined()
        eqidKeyMaps.foreach(e => {
          val (key, value) = e
          pip.set(key, value)
        })
        pip.sync()
        null
      })
    }


    eqidKeyMaps
  }

}
