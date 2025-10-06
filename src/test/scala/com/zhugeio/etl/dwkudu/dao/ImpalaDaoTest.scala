package com.zhugeio.etl.dwkudu.dao

import java.io.{BufferedReader, InputStreamReader}
import java.util
import java.util.function.Consumer

import com.zhugeio.etl.dwkudu.common.MapFormatUtil
import org.junit._

/**
  * Created by hanqi on 17-4-28.
  */
class ImpalaDaoTest {

  @Test
  def createAppTest():Unit={
    ImpalaDao.createApp(36453)
  }

  @Test
  def createEventTest():Unit={
    //ImpalaDao.createEvent(36453,8274238)
  }

  @Test
  def deleteAppTest():Unit ={

    var map:util.Map[String,Object] = new util.HashMap[String,Object]()
    map.put("appId",36453.toInt.toString)
    var appTables: util.List[String] = new util.ArrayList[String]()
    var line:String = null;
    var appTableReader: BufferedReader = new BufferedReader(new InputStreamReader(this.getClass.getClassLoader.getResourceAsStream("table_delete_app")))
    line = appTableReader.readLine()
    while(line != null){
      appTables.add(line.trim)
      line = appTableReader.readLine()
    }
    appTableReader.close()

    appTables.forEach(new Consumer[String] {
      override def accept(t: String) = {
        val sql = MapFormatUtil.format(t,map)
        ImpalaDao.executeSQL(sql)
      }
    })

  }

  @Test
  def deleteEventTest():Unit ={
    var i = 0
    var map:util.Map[String,Object] = new util.HashMap[String,Object]()
    map.put("appId",36453.toInt.toString)
   // map.put("eventId",232323.toInt.toString)
    var appTables: util.List[String] = new util.ArrayList[String]()
    var line:String = null;
    var appTableReader: BufferedReader = new BufferedReader(new InputStreamReader(this.getClass.getClassLoader.getResourceAsStream("table_delete_events")))
    line = appTableReader.readLine()
    while(line != null){
      appTables.add(line.trim)
      line = appTableReader.readLine()
    }
    appTableReader.close()

    appTableReader = new BufferedReader(new InputStreamReader(this.getClass.getClassLoader.getResourceAsStream("eventId")))

    line = appTableReader.readLine().trim
    while(line != null ){
      map.put("eventId",line)

      appTables.forEach(new Consumer[String] {
        override def accept(t: String) = {
          val sql = MapFormatUtil.format(t,map)
          ImpalaDao.executeSQL(sql)
        }
      })

      i=i+1
      println((i)+":"+line)
      line = appTableReader.readLine()
    }


  }
}
