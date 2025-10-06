package com.zhugeio.etl.dwkudu.cache

import com.zhugeio.etl.dwkudu.Config

import java.util.concurrent.ConcurrentHashMap
import com.zhugeio.etl.dwkudu.dao.FrontDao

import scala.collection.convert.decorateAsScala._
import scala.collection.mutable

/**
  * Created by hanqi on 17-6-19.
  */
object FrontCache {

  @volatile
  var eventAttrColumnMap = new ConcurrentHashMap[String, String]().asScala

  @volatile
  var baseCurrentMap = new ConcurrentHashMap[String, String]().asScala

  @volatile
  var openCdpAppidMap = new ConcurrentHashMap[Int, String]().asScala

  @volatile
  var yearweek = new ConcurrentHashMap[Int, Int]().asScala

  @volatile
  var businessMap = mutable.HashSet[String]()

  @volatile
  var cidByAidMap = mutable.HashMap[Int, Int]()

  def initAttrColumnMap(): Unit = {
    val currnetEventAttrColumnMap = FrontDao.getAttrColumnName()
    val baseEventAttrColumnMapTemp = new ConcurrentHashMap[String, String]().asScala
    currnetEventAttrColumnMap.foreach(f => {
      baseEventAttrColumnMapTemp.put(f._1, f._2)
    })
    eventAttrColumnMap = baseEventAttrColumnMapTemp
  }

  def initbaseCurrentMap(): Unit = {
    val currentKudu = FrontDao.getCurrentKuduTable()
    val baseCurrentMapTemp = new ConcurrentHashMap[String, String]().asScala
    currentKudu.foreach(f => {
      baseCurrentMapTemp.put(f._1, f._2)
    })
    baseCurrentMap = baseCurrentMapTemp
  }

  def getCdpConfig(): Unit = {
    val currentKudu = FrontDao.getOpenCdp()
    val baseCurrentMapTemp = new ConcurrentHashMap[Int, String]().asScala
    currentKudu.foreach(f => {
      baseCurrentMapTemp.put(f._1, f._2)
    })
    openCdpAppidMap = baseCurrentMapTemp
  }

  def getyearweek(): Unit = {
    val currentYw = FrontDao.getYw()
    val mapResult = new ConcurrentHashMap[Int, Int]().asScala
    currentYw.foreach(f => {
      mapResult.put(f._1, f._2)
    })
    yearweek = mapResult
  }


  def getCidByAid(): Unit = {
    cidByAidMap = FrontDao.getCompanyIdsByAppId()
  }


  def getBusiness(): Unit = {
    businessMap = FrontDao.getBusiness()
  }

  def init(): Unit = {
    initAttrColumnMap()
    initbaseCurrentMap()
    getCdpConfig()
    getCidByAid()
    getBusiness()


    //2024-09-12 不需要进行 etl_yearkweek 操作
    /*
    val dbtype = Config.getInt(Config.DBTYPE, 1)
    if (dbtype == 2) {
      getyearweek()
    }

     */

  }
}
