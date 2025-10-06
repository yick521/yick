package com.zhugeio.etl.dwkudu.dao

import java.util

import com.zhugeio.etl.dwkudu.DwKuduApp
import com.zhugeio.etl.dwkudu.cache.FrontCache
import org.junit.Test

/**
  * Created by ziwudeng on 1/17/17.
  */
class FrontDaoTest {

  @Test
  def testGetCreatedEventIds(): Unit = {
    var eventList: util.List[String] = new util.ArrayList[String]()
    eventList.add("b_user_event_attr_32031_293")
    eventList.add("b_user_event_attr_32031_347")
    eventList.add("b_user_event_attr_32031_348")
    eventList.add("b_user_event_attr_32031_349")
    println("start:")
    FrontDao.getCreatedEventIds(eventList).foreach(eventName => {
      println("eventName:" + eventName)
    })
  }

  @Test
  def testGenerateNewKudu(): Unit = {
    FrontDao.generateNewKudu("kudu_b_user_event_all_461", 461, "kudu_b_user_event_all_a_461", "kudu_b_user_event_all_b_461")
  }

  @Test
  def testGetCurrentKuduTable(): Unit = {
    val map = FrontDao.getCurrentKuduTable()
    map.foreach(kv => {
      println(kv._1 + "*******" + kv._2)
    })
  }

  @Test
  def testGetAttrColumnName(): Unit = {
    val map = FrontDao.getAttrColumnName()
    map.foreach(kv => {
      println(kv._1 + "*******" + kv._2)
    })
  }

  def testReturn(): Int = {
    FrontCache.init()
    try {
      FrontCache.eventAttrColumnMap("123_123").substring(3).toInt
    } catch {
      case e: Exception => return -1
    }
  }

//  @Test
//  def query() = {
//    FrontCache.initEventattrPublic()
//    //    println(FrontDao.getEventAttrConfict())
//  }

//  @Test
//  def query() = {
//    FrontCache.initEventattrPublic()
//    //    println(FrontDao.getEventAttrConfict())
//  }

  @Test
  def testGetNullNumber(): Unit = {
    printf(testReturn() + "");
  }
}
