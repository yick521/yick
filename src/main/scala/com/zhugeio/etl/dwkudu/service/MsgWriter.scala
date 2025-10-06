package com.zhugeio.etl.dwkudu.service

import java.util.concurrent.{Callable, Executors, Future, ThreadPoolExecutor}
import com.zhugeio.etl.dwkudu.Config
import com.zhugeio.etl.dwkudu.cache.FrontCache
import com.zhugeio.etl.dwkudu.common.{FileUniqer, TableNameUtil}
import com.zhugeio.etl.dwkudu.dao.{DorisDao, FrontDao, KuduDao}
import org.apache.log4j.Logger

import scala.collection.mutable.ArrayBuffer
import scala.collection.JavaConverters._

/**
  * Created by ziwudeng on 12/21/16.
  */
object MsgWriter {

  val poolSize: Int = Config.getInt(Config.WRITE_POOL)

  val logger: Logger = Logger.getLogger(this.getClass)

  val executorService: ThreadPoolExecutor = Executors.newFixedThreadPool(poolSize).asInstanceOf[ThreadPoolExecutor]

  val dbtype = Config.getInt(Config.DBTYPE, 1)

  def write(map: collection.Map[String, collection.Seq[String]]): Unit = {

    val futures = new ArrayBuffer[Future[String]]()
    map.foreach(m => {
      futures += executorService.submit(new Callable[String] {
        override def call(): String = {
          execute(m._1, m._2)
          ""
        }
      });
    })

    futures.foreach(f => {
      try {
        f.get()
      } catch {
        case e: Exception => {
          logger.error("write error", e);
          throw new RuntimeException(e);
        }
      }
    })
  }

  def execute(key: String, value: collection.Seq[String]): Unit = {
    val tableName = getTableName(key)
    val appid = getAppId(key)
    if (value.isEmpty) {
      return
    }
    if (dbtype == 2) {
      handleDorisDB(tableName, value)
    } else {
      handleDB(tableName, value, appid)
    }
  }

  def getAppId(mapKey: String): String = {
    if (mapKey.startsWith("b_user_event_attr") || mapKey.startsWith("kudu_b_user_event_attr")) {
      mapKey.split("&")(1).split("_")(0)
    } else {
      mapKey.split("-")(1).split("_")(0)
    }
  }

  def getTableName(mapKey: String): String = {
    if (mapKey.startsWith("b_user_event_attr") || mapKey.startsWith("kudu_b_user_event_attr")) {
      mapKey.replaceAll("&", "_")
    } else {
      mapKey.replaceAll("-", "_")
    }
  }

  def handleDB(tableName: String, data: collection.Seq[String], appid: String): Unit = {
    //去重
    val tableType = TableNameUtil.getTableType(tableName)

    //入库
    tableType match {
      case TableNameUtil.B_USER => {
        val uniqList = handleUniq(data, List[Integer](0, 1).toArray[Integer]);
        KuduDao.handleUser(tableName, uniqList.asJava)
      };
      case TableNameUtil.B_DEVICE => {
        handleDevice(tableName, data)
      };
      case TableNameUtil.B_USER_PROPERTY => {
        val uniqList = handleUniq(data, List[Integer](0, 1).toArray[Integer]);
        KuduDao.handleUserProp(tableName, appid, uniqList.asJava)
      };
      case TableNameUtil.B_USER_EVENT_ALL => {
        val uniqList = handleUniq(data, List[Integer](0, 1, 2, 3, 4, 5).toArray[Integer]);
        val tableKUDUName = FrontCache.baseCurrentMap.get(tableName).get
        KuduDao.handleEventAll(tableKUDUName, uniqList.asJava)
      };
      case TableNameUtil.B_USER_EVENT_ATTR => {
        val uniqList = handleUniq(data, List[Integer](0, 1, 2, 3, 4, 5).toArray[Integer]);
        val lastIndex = tableName.lastIndexOf("_")
        val tmpName = tableName.substring(0, lastIndex)
        val tableKUDUName = FrontCache.baseCurrentMap(tmpName)
        KuduDao.handleEventAttr(tableKUDUName, uniqList.asJava)
      };
    }
  }

  def handleDorisDB(tableName: String, data: collection.Seq[String]): Unit = {
    //去重
    val tableType = TableNameUtil.getTableType(tableName)

    //入库
    tableType match {
      case TableNameUtil.B_USER => {
        val uniqList = handleUniq(data, List[Integer](0, 1).toArray[Integer]);
        DorisDao.handleUser(tableName, uniqList.asJava)
      };
      case TableNameUtil.B_DEVICE => {
        handleDeviceDoris(tableName, data)
      };
      case TableNameUtil.B_USER_PROPERTY => {
        val uniqList = handleUniq(data, List[Integer](0, 1).toArray[Integer]);
        DorisDao.handleUserProp(tableName, uniqList.asJava)
      };
      case TableNameUtil.B_USER_EVENT_ATTR_DORIS => {
        val uniqList = handleUniq(data, List[Integer](0, 1, 2, 3, 4, 5).toArray[Integer]);
        DorisDao.handleEventAttr(tableName, uniqList.asJava)
      };
      case _ => {

      }
    }
  }


  def handleDevice(tableName: String, data: collection.Seq[String]): Unit = {
    handleDeviceEmpty(tableName, data);
    handleDeviceNotEmpty(tableName, data);
  }

  def handleDeviceDoris(tableName: String, data: collection.Seq[String]): Unit = {
    handleDeviceEmptyDoris(tableName, data);
    handleDeviceNotEmptyDoris(tableName, data);
  }

  def handleDeviceEmptyDoris(tableName: String, data: collection.Seq[String]): Unit = {
    val uniqBufferEmpty: collection.mutable.Buffer[String] = new collection.mutable.ArrayBuffer[String]()
    FileUniqer.uniqDeviceEmpty(data.asJava, uniqBufferEmpty.asJava, List[Integer](0).toArray[Integer])
    DorisDao.handleDeviceEmpty(tableName, uniqBufferEmpty.asJava)
  }

  def handleDeviceNotEmptyDoris(tableName: String, data: collection.Seq[String]): Unit = {
    val uniqBufferNotEmpty: collection.mutable.Buffer[String] = new collection.mutable.ArrayBuffer[String]()
    FileUniqer.uniqDeviceNotEmpty(data.asJava, uniqBufferNotEmpty.asJava, List[Integer](0).toArray[Integer])
    DorisDao.handleDeviceNotEmpty(tableName, uniqBufferNotEmpty.asJava)
  }


  def handleDeviceEmpty(tableName: String, data: collection.Seq[String]): Unit = {
    val uniqBufferEmpty: collection.mutable.Buffer[String] = new collection.mutable.ArrayBuffer[String]()
    FileUniqer.uniqDeviceEmpty(data.asJava, uniqBufferEmpty.asJava, List[Integer](0).toArray[Integer])
    KuduDao.handleDeviceEmpty(tableName, uniqBufferEmpty.asJava)
  }

  def handleDeviceNotEmpty(tableName: String, data: collection.Seq[String]): Unit = {
    val uniqBufferNotEmpty: collection.mutable.Buffer[String] = new collection.mutable.ArrayBuffer[String]()
    FileUniqer.uniqDeviceNotEmpty(data.asJava, uniqBufferNotEmpty.asJava, List[Integer](0).toArray[Integer])
    KuduDao.handleDeviceNotEmpty(tableName, uniqBufferNotEmpty.asJava)
  }


  def handleUniq(data: collection.Seq[String], indexes: Array[Integer]): collection.mutable.Buffer[String] = {
    FileUniqer.uniq(data.asJava, indexes).asScala
  }


  def handleUniq(data: collection.Seq[String]): collection.mutable.Buffer[String] = {
    FileUniqer.uniq(data.asJava, List[Integer](0, 1, 2, 3, 4, 5).toArray[Integer]).asScala
  }
}
