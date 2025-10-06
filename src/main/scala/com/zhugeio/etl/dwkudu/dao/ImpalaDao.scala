package com.zhugeio.etl.dwkudu.dao

import java.io.{BufferedReader, InputStreamReader}
import java.util
import java.util.function.Consumer

import com.zhugeio.etl.dwkudu.common.MapFormatUtil
import com.zhugeio.etl.dwkudu.db.Datasource
import org.springframework.jdbc.UncategorizedSQLException
import org.springframework.jdbc.core.support.JdbcDaoSupport

/**
  * Created by hanqi on 17-3-29.
  */
object ImpalaDao extends JdbcDaoSupport {
  this.setDataSource(Datasource.impalaDS)

  var appTables: util.List[String] = new util.ArrayList[String]()
  var appDataQualityTables: util.List[String] = new util.ArrayList[String]()
  var tableList: util.List[String] = new util.ArrayList[String]()

  def init(): Unit = {
    var line: String = null;
    val appTableReader: BufferedReader = new BufferedReader(new InputStreamReader(this.getClass.getClassLoader.getResourceAsStream("table_app")))
    line = appTableReader.readLine()
    while (line != null) {
      appTables.add(line.trim)
      line = appTableReader.readLine()
    }
    appTableReader.close()

    val tableListReader: BufferedReader = new BufferedReader(new InputStreamReader(this.getClass.getClassLoader.getResourceAsStream("tableList")))
    line = tableListReader.readLine()
    while (line != null) {
      tableList.add(line.trim)
      line = tableListReader.readLine()
    }
    tableListReader.close()

  }

  init()

  def createApp(appId: Int): Unit = {
    val map: util.Map[String, Object] = new util.HashMap[String, Object]()
    map.put("appId", appId.toString)
    appTables.forEach(new Consumer[String] {
      override def accept(t: String) = {
        val sql = MapFormatUtil.format(t, map)
        executeSQL(sql)
      }
    })
  }

  def createAppTableForDataQuality(appId: Int): Unit = {
    val map: util.Map[String, Object] = new util.HashMap[String, Object]()
    map.put("appId", appId.toString)
    appDataQualityTables.forEach(new Consumer[String] {
      override def accept(t: String) = {
        val sql = MapFormatUtil.format(t, map)
        executeSQL(sql)
      }
    })
  }

  /**
    * 判断新建的表是否创建成功
    *
    */
  def isSuccessful(appId: Int): Unit = {
    val map: util.Map[String, Object] = new util.HashMap[String, Object]()
    map.put("appId", appId.toString)
    var is = false
    tableList.forEach(new Consumer[String] {
      override def accept(t: String) = {
        val tableName = MapFormatUtil.format(t, map)
        try {
          ImpalaDao.querySQL("select  1 from " + tableName + " limit 1 ")
        } catch {
          case e: UncategorizedSQLException => {
            println(e)
            ImpalaDao.executeSQL("drop table if exists " + tableName)
            is = true
          }
        }
      }
    })
    if (is) {
      ImpalaDao.createApp(appId)
      isSuccessful(appId)
    }
  }

  def executeSQL(sql: String): Unit = {
    this.getJdbcTemplate.execute(sql)
  }

  def querySQL(sql: String) = {
    this.getJdbcTemplate.queryForList(sql)
  }

  def getYwByDay(day: Int): Integer = {
    val sql = s"select yearweek($day) "
    this.getJdbcTemplate.queryForObject(sql, classOf[Integer])
  }


}
