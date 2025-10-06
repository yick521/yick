package com.zhugeio.etl.dwkudu.dao

import java.io.{BufferedReader, InputStreamReader}

import com.zhugeio.etl.dwkudu.Config
import com.zhugeio.etl.dwkudu.cache.FrontCache.openCdpAppidMap
import org.apache.kudu.client._
import java.util.List

import com.zhugeio.etl.dwkudu.common.{TableNameUtil, ZGMethod}

import scala.collection.mutable

/**
  * Created by hanqi on 17-4-26.
  */
object KuduDao {

  val kuduMaster: String = Config.getProp(Config.KUDU_MASTER)
  val client: KuduClient = new KuduClient.KuduClientBuilder(kuduMaster).build
  val batchDataNum = Config.getInt(Config.BATCH_DATANUM)
  val mutationBuffer = Config.getInt(Config.MUTATION_BUFFER)
  val impalaDB = Config.getProp(Config.IMPALA_DB)
  var tableModeMap: mutable.HashMap[String, Array[String]] = new mutable.HashMap[String, Array[String]]()

  def init(): Unit = {
    val bufferedReader: BufferedReader = new BufferedReader(new InputStreamReader(this.getClass.getClassLoader.getResourceAsStream("TableMode")))
    var line: String = bufferedReader.readLine()
    while (line != null) {
      val tableInfo = line.split("=")
      tableModeMap += (tableInfo(0) -> tableInfo(1).split(","))
      line = bufferedReader.readLine()
    }
  }

  init()

  def handleUpsert(tableName: String, appid: String, kuduData: List[String]): Unit = {
    val tmpTableName = tableName.split("\\.")(1)
    val userTable = client.openTable(tableName)
    val dataNum = kuduData.size()
    val session = client.newSession
    session.setFlushMode(SessionConfiguration.FlushMode.MANUAL_FLUSH)
    session.setMutationBufferSpace(mutationBuffer)
    for (i <- 0 until dataNum) {
      val dataArr = kuduData.get(i).split("\t")
      val upsert = userTable.newUpsert()
      val row = upsert.getRow
      var tableType = TableNameUtil.getTableType(tmpTableName)
      if ("b_user_property_".equals(tableType) && openCdpAppidMap.contains(appid.toInt)) {
        tableType = "b_user_property_cdp_"
      }
      val columnInfo = tableModeMap(tableType)
      for (i <- columnInfo.indices) {
        columnInfo(i) match {
          case "Long" => rowLong(row, ZGMethod.ensureDBLong(dataArr(i), Long.MinValue, Long.MaxValue), i)
          case "Int" => rowInt(row, ZGMethod.ensureDBInt(dataArr(i), Integer.MIN_VALUE, Integer.MAX_VALUE), i)
          case "SmallInt" => rowShort(row, ZGMethod.ensureDBInt(dataArr(i), Integer.MIN_VALUE, Integer.MAX_VALUE), i)
          case "String" => rowString(row, dataArr(i), i)
          case _ => throw new RuntimeException("table name invalid," + tmpTableName)
        }
      }
      session.apply(upsert)
      if (((i + 1) % batchDataNum) == 0) {
        session.flush()
      }
    }
    if ((dataNum % batchDataNum) != 0) {
      session.flush()
    }
    session.close()
  }

  def handleUpsert(tableName: String, kuduData: List[String]): Unit = {
    val tmpTableName = tableName.split("\\.")(1)
    val userTable = client.openTable(tableName)
    val dataNum = kuduData.size()
    val session = client.newSession
    session.setFlushMode(SessionConfiguration.FlushMode.MANUAL_FLUSH)
    session.setMutationBufferSpace(mutationBuffer)
    for (i <- 0 until dataNum) {
      val dataArr = kuduData.get(i).split("\t")
      val upsert = userTable.newUpsert()
      val row = upsert.getRow
      val tableType = TableNameUtil.getTableType(tmpTableName)
      val columnInfo = tableModeMap(tableType)
      for (i <- columnInfo.indices) {
        columnInfo(i) match {
          case "Long" => rowLong(row, ZGMethod.ensureDBLong(dataArr(i), Long.MinValue, Long.MaxValue), i)
          case "Int" => rowInt(row, ZGMethod.ensureDBInt(dataArr(i), Integer.MIN_VALUE, Integer.MAX_VALUE), i)
          case "SmallInt" => rowShort(row, ZGMethod.ensureDBInt(dataArr(i), Integer.MIN_VALUE, Integer.MAX_VALUE), i)
          case "String" => rowString(row, ZGMethod.ensureDBTextLength(256, dataArr(i)), i)
          case _ => throw new RuntimeException("table name invalid," + tmpTableName)
        }
      }
      session.apply(upsert)
      if (((i + 1) % batchDataNum) == 0) {
        session.flush()
      }
    }
    if ((dataNum % batchDataNum) != 0) {
      session.flush()
    }
    session.close()
  }

  def handleInsert(tableName: String, kuduData: List[String]): Unit = {
    val tmpTableName = tableName.split("\\.")(1)
    val userTable = client.openTable(tableName)
    val dataNum = kuduData.size()
    val session = client.newSession
    session.setFlushMode(SessionConfiguration.FlushMode.MANUAL_FLUSH)
    session.setMutationBufferSpace(mutationBuffer)
    for (i <- 0 until dataNum) {
      val dataArr = kuduData.get(i).split("\t")
      val insert = userTable.newInsert()
      val row = insert.getRow
      val columnInfo = tableModeMap(TableNameUtil.getTableType(tmpTableName))
      for (i <- columnInfo.indices) {
        columnInfo(i) match {
          case "Long" => rowLong(row, ZGMethod.ensureDBLong(dataArr(i), Long.MinValue, Long.MaxValue), i)
          case "Int" => rowInt(row, ZGMethod.ensureDBInt(dataArr(i), Integer.MIN_VALUE, Integer.MAX_VALUE), i)
          case "SmallInt" => rowShort(row, ZGMethod.ensureDBInt(dataArr(i), Integer.MIN_VALUE, Integer.MAX_VALUE), i)
          case "String" => rowString(row, ZGMethod.ensureDBTextLength(256, dataArr(i)), i)
          case _ => throw new RuntimeException("columnInfo is invalid," + columnInfo(i))
        }
      }
      session.apply(insert)
      if (((i + 1) % batchDataNum) == 0) {
        session.flush()
      }
    }
    if ((dataNum % batchDataNum) != 0) {
      session.flush()
    }
    session.close()
  }

  def handleDataQualityUpsert(tableName: String, kuduData: List[String]): Unit = {
    val tmpTableName = tableName.split("\\.")(1)
    val userTable = client.openTable(tableName)
    val dataNum = kuduData.size()
    val session = client.newSession
    session.setFlushMode(SessionConfiguration.FlushMode.MANUAL_FLUSH)
    session.setMutationBufferSpace(mutationBuffer)
    for (i <- 0 until dataNum) {
      val dataArr = kuduData.get(i).split("\t")
      val upsert = userTable.newUpsert()
      val row = upsert.getRow
      val tableType = TableNameUtil.getTableType(tmpTableName)
      val columnInfo = tableModeMap(tableType)
      for (i <- columnInfo.indices) {
        columnInfo(i) match {
          case "Long" => rowLong(row, ZGMethod.ensureDBLong(dataArr(i), Long.MinValue, Long.MaxValue), i)
          case "Int" => rowInt(row, ZGMethod.ensureDBInt(dataArr(i), Integer.MIN_VALUE, Integer.MAX_VALUE), i)
          case "SmallInt" => rowShort(row, ZGMethod.ensureDBInt(dataArr(i), Integer.MIN_VALUE, Integer.MAX_VALUE), i)
          case "String" => rowString(row, ZGMethod.ensureDBTextLength(250000, dataArr(i)), i)
          case _ => throw new RuntimeException("table name invalid," + tmpTableName)
        }
      }
      session.apply(upsert)
      if (((i + 1) % batchDataNum) == 0) {
        session.flush()
      }
    }
    if ((dataNum % batchDataNum) != 0) {
      session.flush()
    }
    session.close()
  }

  def handleDataQualityInsert(tableName: String, kuduData: List[String]): Unit = {
    val tmpTableName = tableName.split("\\.")(1)
    val userTable = client.openTable(tableName)
    val dataNum = kuduData.size()
    val session = client.newSession
    session.setFlushMode(SessionConfiguration.FlushMode.MANUAL_FLUSH)
    session.setMutationBufferSpace(mutationBuffer)
    for (i <- 0 until dataNum) {
      val dataArr = kuduData.get(i).split("\t")
      val insert = userTable.newInsert()
      val row = insert.getRow
      val columnInfo = tableModeMap(TableNameUtil.getTableType(tmpTableName))
      for (i <- columnInfo.indices) {
        columnInfo(i) match {
          case "Long" => rowLong(row, ZGMethod.ensureDBLong(dataArr(i), Long.MinValue, Long.MaxValue), i)
          case "Int" => rowInt(row, ZGMethod.ensureDBInt(dataArr(i), Integer.MIN_VALUE, Integer.MAX_VALUE), i)
          case "SmallInt" => rowShort(row, ZGMethod.ensureDBInt(dataArr(i), Integer.MIN_VALUE, Integer.MAX_VALUE), i)
          case "String" => rowString(row, ZGMethod.ensureDBTextLength(250000, dataArr(i)), i)
          case _ => throw new RuntimeException("columnInfo is invalid," + columnInfo(i))
        }
      }
      session.apply(insert)
      if (((i + 1) % batchDataNum) == 0) {
        session.flush()
      }
    }
    if ((dataNum % batchDataNum) != 0) {
      session.flush()
    }
    session.close()
  }

  def handleUser(tableName: String, kuduData: List[String]): Unit = {
    handleUpsert(impalaDB + "." + tableName, kuduData)
  }

  def handleUserProp(tableName: String, appid: String, kuduData: List[String]): Unit = {
    handleUpsert(impalaDB + "." + tableName, appid, kuduData)
  }


  def handleDeviceNotEmpty(tableName: String, kuduData: List[String]): Unit = {
    handleUpsert(impalaDB + "." + tableName, kuduData)
  }

  def handleDeviceEmpty(tableName: String, kuduData: List[String]): Unit = {
    handleInsert(impalaDB + "." + tableName, kuduData)
  }

  def handleEventAll(tableName: String, kuduData: List[String]): Unit = {
    handleInsert(impalaDB + "." + tableName, kuduData)
  }

  def handleEventAttr(tableName: String, kuduData: List[String]): Unit = {
    handleInsert(impalaDB + "." + tableName, kuduData)
  }

  def rowLong(partialRow: PartialRow, str: String, index: Int) = {
    if (!str.equals("\\N")) {
      partialRow.addLong(index, str.toLong)
    }
  }

  def rowInt(partialRow: PartialRow, str: String, index: Int) = {
    if (!str.equals("\\N")) {
      partialRow.addInt(index, str.toInt)
    }
  }

  def rowShort(partialRow: PartialRow, str: String, index: Int) = {
    if (!str.equals("\\N")) {
      partialRow.addShort(index, str.toShort)
    }
  }

  def rowString(partialRow: PartialRow, str: String, index: Int) = {
    if (!str.equals("\\N")) {
      partialRow.addString(index, str)
    }
  }

}
