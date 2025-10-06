package com.zhugeio.etl.dwkudu.dao

import java.util
import com.zhugeio.etl.dwkudu.Config
import com.zhugeio.etl.dwkudu.db.Datasource
import org.springframework.jdbc.core.namedparam.{MapSqlParameterSource, NamedParameterJdbcTemplate}
import org.springframework.jdbc.core.support.JdbcDaoSupport

import scala.collection.convert.decorateAsScala._
import scala.collection.mutable

/**
  * Created by hanqi on 17-3-29.
  */
object FrontDao extends JdbcDaoSupport {

  this.setDataSource(Datasource.front)

  val namedParameterJdbcTemplate = new NamedParameterJdbcTemplate(this.getDataSource)

  val dbtype = Config.getInt(Config.DBTYPE, 1)

  val eventIds_sql = Config.getProp(Config.EVENTIDS_SQL)

  def getCreatedAppIds(appIds: java.util.List[String]): Set[Integer] = {
    if (appIds.size() == 0) {
      return new util.ArrayList[Integer]().asScala.toSet
    }
    var sql = "select app_id from app_create_notice_kudu where app_id in (:appIds) and created = 1"
    if (dbtype == 2) {
      sql = "select app_id from app_create_notice_doris where app_id in (:appIds) and created = 1"
    }
    val parameterSource = new MapSqlParameterSource()
    parameterSource.addValue("appIds", appIds)
    val list = this.namedParameterJdbcTemplate.queryForList(sql, parameterSource, classOf[Integer])
    list.asScala.toSet
  }

  def getCreatedEventIds(eventIds: java.util.List[String]): Set[String] = {
    if (eventIds.size() == 0) {
      return new util.ArrayList[String]().asScala.toSet
    }
    val sql = "select a.tableName from(select concat(\"b_user_event_attr_\",app_id,\"_\",event_id) tableName from event_create_notice_kudu) as a where a.tableName in (:eventIds)"
    val parameterSource = new MapSqlParameterSource()
    parameterSource.addValue("eventIds", eventIds)
    val list = this.namedParameterJdbcTemplate.queryForList(sql, parameterSource, classOf[String]);
    list.asScala.toSet
  }

  def updateAppCreateNoticeRecord(appId: Integer): Unit = {
    var sql = "update app_create_notice_kudu set created = 1,update_time = now() where app_id = ?"
    if (dbtype == 2) {
      sql = "update app_create_notice_doris set created = 1,update_time = now() where app_id = ?"
    }
    this.getJdbcTemplate.update(sql, appId)
  }

  //数据质量新增
  def updateAppCreateNoticeRecordForDataQuality(appId: Integer): Unit = {
    val sql = "update app_create_data_quality_notice_kudu set created = 1,update_time = now() where app_id = ?"
    this.getJdbcTemplate.update(sql, appId)
  }

  def generateAppCreateNoticeRecord(appId: Integer): Unit = {
    var sql = "insert ignore into app_create_notice_kudu(app_id,created,insert_time,update_time) values (?,0,now(),now())"
    if (dbtype == 2) {
      sql = "insert ignore into app_create_notice_doris(app_id,created,insert_time,update_time) values (?,0,now(),now())"
    }
    this.getJdbcTemplate.update(sql, appId)
  }

  def getAppCreateNoticeRecordStatus(appId: Integer): Int = {
    var sql = "select created from app_create_notice_kudu where app_id = ? for update"
    if (dbtype == 2) {
      sql = "select created from app_create_notice_doris where app_id = ? for update"
    }
    this.getJdbcTemplate.queryForObject(sql, classOf[Integer], appId)
  }

  def insertAppEventCreate(appId: Integer, eventId: Integer): Unit = {
    val sql = "insert into event_create_notice_kudu (app_id,event_id,created,insert_time,update_time) values (?,?,1,now(),now()) on DUPLICATE KEY update created = 1 ,update_time=now()"
    this.getJdbcTemplate.update(sql, appId, eventId)
  }

  //数据质量新增
  def generateAppCreateNoticeRecordForDataQuality(appId: Integer): Unit = {
    val sql = "insert ignore into app_create_data_quality_notice_kudu(app_id,created,insert_time,update_time) values (?,0,now(),now())"
    this.getJdbcTemplate.update(sql, appId)
  }

  //数据质量新增
  def getAppCreateNoticeRecordStatusForDataQuality(appId: Integer): Int = {
    val sql = "select created from app_create_data_quality_notice_kudu where app_id = ? for update"
    this.getJdbcTemplate.queryForObject(sql, classOf[Integer], appId)
  }

  /**
    * 获取事件属性对应的列名
    *
    * @return
    */
  def getAttrColumnName(): Map[String, String] = {
    //val sql = "select event_id,attr_id,column_name from event_attr"
    val sql = eventIds_sql
    val list = this.getJdbcTemplate.queryForList(sql)
    var mapResult = Map[String, String]()

    val iterator = list.iterator()
    while (iterator.hasNext) {
      val row = iterator.next()
      val eventId = row.get("event_id").asInstanceOf[Long].toInt;
      val attrId = row.get("attr_id").asInstanceOf[Long].toInt;
      val CN = row.get("column_name").asInstanceOf[String];
      mapResult = mapResult.+(s"${eventId}_${attrId}" -> CN);
    }
    mapResult
  }

  /**
    * 获取当前kudu表
    */
  def getCurrentKuduTable(): Map[String, String] = {

    val sql = "select base_name,current_name from kudu_exchange"
    val list = this.getJdbcTemplate.queryForList(sql)
    var mapResult = Map[String, String]()

    val iterator = list.iterator()
    while (iterator.hasNext) {
      val row = iterator.next()
      val baseName = row.get("base_name").asInstanceOf[String];
      val CN = row.get("current_name").asInstanceOf[String];
      mapResult = mapResult.+(baseName -> CN);
    }
    mapResult
  }

  /**
    * 获取开启cdp 的应用
    *
    * @return
    */
  def getOpenCdp(): Map[Int, String] = {
    val sql = "select app_id,app_config from app_custom_config where  app_config_type = 'id_mapping' and app_config = 'true' and app_id in (SELECT id from company_app WHERE is_delete = 0 and `stop` = 0)"
    val list = this.getJdbcTemplate.queryForList(sql)
    var mapResult = Map[Int, String]()
    val iterator = list.iterator()
    while (iterator.hasNext) {
      val row = iterator.next()
      val appId = row.get("app_id").asInstanceOf[Int];
      val config = row.get("app_config").asInstanceOf[String];
      mapResult = mapResult.+(appId -> config);
    }
    mapResult
  }

  /**
    * 生成新的kudu_exchange记录
    */
  def generateNewKudu(baseName: String, appId: Integer, currentName: String, oldName: String): Unit = {
    val sql = "insert ignore into kudu_exchange(base_name,app_id,current_name,old_name,update_day,create_time,update_time) value(?,?,?,?,date_format(now(),'%Y%m%d'),now(),now())"
    this.getJdbcTemplate.update(sql, baseName, appId, currentName, oldName)
  }

  def getBatchStatus(): Option[Integer] = {
    val sql = "select status from exchange_batch where batch_id = concat('day:',date_format(now(),'%Y%m%d'));"
    val list = this.getJdbcTemplate.queryForList(sql);
    if (list.isEmpty) {
      None
    } else {
      Some(list.get(0).get("status").asInstanceOf[Integer])
    }
  }

  /**
    * 获取公共属性表
    *
    */
  def getEventattrPublic() = {
    val sql = "select app_id ,serial_number,event_attr_name from event_attr_public where is_start = 1 "
    val list = this.getJdbcTemplate.queryForList(sql)
    list
  }

  def getEventAttrConfict() = {
    val sql = "select app_id,attr_id,public_number from event_attr_confict"
    val list = this.getJdbcTemplate.queryForList(sql)
    list
  }

  def getYw() = {
    val sql = "select day,year_week from etl_yearkweek "
    this.getJdbcTemplate.queryForList(sql)
    val list = this.getJdbcTemplate.queryForList(sql)
    var mapResult = Map[Int, Int]()
    val iterator = list.iterator()
    while (iterator.hasNext) {
      val row = iterator.next()
      val day = row.get("day").asInstanceOf[Int];
      val year_week = row.get("year_week").asInstanceOf[Int];
      mapResult = mapResult.+(day -> year_week);
    }
    mapResult
  }

  def getYwByDay(day: Int): Integer = {
    val sql = s"select yearweek($day,1) "
    this.getJdbcTemplate.queryForObject(sql, classOf[Integer])
  }

  def setYwByDay(day: Int, yw: Int): Unit = {
    val sql = s"INSERT IGNORE `etl_yearkweek` (`day`, `year_week`) VALUES ('$day', $yw);"
    this.getJdbcTemplate.update(sql)
  }

  def getBusiness() = {
    val sql = s"select company_id,identifier from business  where del = 0 and state = 1 "
    val list = this.getJdbcTemplate.queryForList(sql)
    val result = new mutable.HashSet[String]()
    val iterator = list.iterator()
    while (iterator.hasNext) {
      val row = iterator.next()
      val company_id = row.get("company_id").asInstanceOf[Int];
      val identifier = row.get("identifier").asInstanceOf[String];
      result.add(company_id + "_" + identifier)
    }
    result
  }


  def getCompanyIdsByAppId(): mutable.HashMap[Int, Int] = {
    val sql = "select id,company_id from company_app"
    val list = this.getJdbcTemplate.queryForList(sql);
    val mapResult = new mutable.HashMap[Int, Int]()
    val iterator = list.iterator()
    while (iterator.hasNext) {
      val row = iterator.next()
      val appId = row.get("id").asInstanceOf[Int];
      val companyId = row.get("company_id").asInstanceOf[Int]
      mapResult += (appId -> companyId)
    }
    mapResult
  }


}
