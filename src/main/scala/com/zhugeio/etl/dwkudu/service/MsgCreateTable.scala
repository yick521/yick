package com.zhugeio.etl.dwkudu.service

import com.zhugeio.etl.dwkudu.Config

import java.util
import java.util.concurrent.{Callable, Executors, Future}

import com.zhugeio.etl.dwkudu.cache.FrontCache
import com.zhugeio.etl.dwkudu.dao.{FrontDao, ImpalaDao}
import org.apache.log4j.Logger
import org.springframework.jdbc.datasource.DataSourceTransactionManager
import org.springframework.transaction.support.{TransactionCallbackWithoutResult, TransactionTemplate}
import org.springframework.transaction.{PlatformTransactionManager, TransactionStatus}

import com.zhugeio.etl.dwkudu.dao.{FrontDao, ImpalaDao}

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

/**
  * Created by hanqi on 17-4-29.
  */
object MsgCreateTable {

  val logger = Logger.getLogger(this.getClass);
  val executorService = Executors.newSingleThreadExecutor()
  var txManager: PlatformTransactionManager = new DataSourceTransactionManager(FrontDao.getDataSource);
  var txTemplate: TransactionTemplate = new TransactionTemplate(txManager);
  val dbtype = Config.getInt(Config.DBTYPE, 1)

  def createTable(map: collection.Map[String, collection.Seq[String]]): Unit = {
    println("MsgCreateTable tables:" + map.size)
    val keySet: collection.mutable.Set[String] = new mutable.HashSet[String]()
    getCreateInfo(map, keySet)

    if (keySet.isEmpty) {
      logger.info("there is no app or event to create.")
      return
    }

    val futures = new ArrayBuffer[Future[String]]()
    keySet.foreach(elem => {
      futures += executorService.submit(new Callable[String] {
        override def call(): String = {
          execute(elem)
          ""
        }
      });
    })

    futures.foreach(f => {
      try {
        f.get()
      } catch {
        case e: Exception => {
          logger.error("create warehouse tables error", e);
          throw new RuntimeException(e);
        }
      }
    })
  }

  def getCreateInfo(map: collection.Map[String, collection.Seq[String]], keySet: collection.mutable.Set[String]): Unit = {

    for (str <- map.keySet) {
      if (str.startsWith("kudu_b_user_event_attr")) {
        keySet += getEventInfo(str)
      } else {
        if(str.startsWith("b_user_event_attr")){
          keySet += getAppInfoWithAttr(str)
        }else{
          keySet += getAppInfo(str)
        }
      }
    }
    val appList: util.List[String] = new util.ArrayList[String]()
    val eventList: util.List[String] = new util.ArrayList[String]()
    keySet.foreach(elem => {
      if (elem.startsWith("a")) {
        appList.add(elem.split("_")(1))
      } else {
        eventList.add("kudu_b_user_event_attr_" + elem.split("_")(1) + "_" + elem.split("_")(2))
      }
    })

    if (appList.size() != 0) {
      FrontDao.getCreatedAppIds(appList).foreach(appId => {
        keySet.remove("a_" + appId.toString)
      })
    }

    if (eventList.size() != 0) {
      FrontDao.getCreatedEventIds(eventList).foreach(attrName => {
        keySet.remove("b_" + attrName.split("_")(4) + "_" + attrName.split("_")(5))
      })
    }
  }

  def execute(elem: String): Unit = {
    if (elem.startsWith("a")) {
      val appId = elem.split("_")(1).toInt
      FrontDao.generateAppCreateNoticeRecord(appId)
      txTemplate.execute(new TransactionCallbackWithoutResult() {
        override def doInTransactionWithoutResult(status: TransactionStatus): Unit = {
          try {
            logger.info("before get lock appId:" + appId)
            val status = FrontDao.getAppCreateNoticeRecordStatus(appId)
            logger.info("appId:" + appId + "status :" + status)
            if (status == 0) {
              logger.info("begin create imapla tables appId:" + appId)
              ImpalaDao.createApp(appId)
              if (dbtype == 1) {
              ImpalaDao.isSuccessful(appId)
              FrontDao.updateAppCreateNoticeRecord(appId)
              FrontDao.generateNewKudu(s"kudu_b_user_event_all_${appId}", appId, s"kudu_b_user_event_all_a_${appId}", s"kudu_b_user_event_all_b_${appId}")
              FrontDao.generateNewKudu(s"kudu_b_user_event_attr_${appId}", appId, s"kudu_b_user_event_attr_a_${appId}", s"kudu_b_user_event_attr_b_${appId}")
              FrontCache.baseCurrentMap += (s"kudu_b_user_event_all_${appId}" -> s"kudu_b_user_event_all_a_${appId}")
              FrontCache.baseCurrentMap += (s"kudu_b_user_event_attr_${appId}" -> s"kudu_b_user_event_attr_a_${appId}")
              } else {
                FrontDao.updateAppCreateNoticeRecord(appId)
              }
              logger.info("create App:" + appId)
            } else {
              logger.info("The appId:" + appId + "'s warehouse tables have created")
            }
          } catch {
            case e: Exception => {
              throw new RuntimeException("create warehouse tables fail ", e);
            }
          }
        }
      })
    } else {
      val appId = elem.split("_")(1).toInt
      val eventId = elem.split("_")(2).toInt
      logger.info("new AppEvent:appId[" + appId + "],eventId[" + eventId + "]")
    }
  }

  def getAppInfo(mapKey: String): String = {
    "a_" + mapKey.split("-")(1).split("_")(0)
  }
  def getAppInfoWithAttr(mapKey: String): String = {
    "a_" + mapKey.split("&")(1).split("_")(0)
  }
  def getEventInfo(rawTableName: String): String = {
    "b_" + rawTableName.split("&")(1)
  }
}
