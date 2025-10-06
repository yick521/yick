package com.zhugeio.etl.dwkudu

import java.io.{BufferedReader, File, FileInputStream, InputStreamReader}
import java.text.SimpleDateFormat
import java.util
import java.util.Calendar

import com.zhugeio.etl.dwkudu.common.ZGMethod
import com.zhugeio.etl.dwkudu.dao.KuduDao.{client, mutationBuffer, rowLong}
import com.zhugeio.etl.dwkudu.service.{JsonService, MainService, MsgCreateTable, MsgParseService, MsgTransfer}
import org.apache.kudu.client.SessionConfiguration
import org.junit.Test

import scala.collection.convert.decorateAsScala._
import scala.collection.mutable
import scala.collection.mutable.{HashMap, ListBuffer}

/**
  * Created by Administrator on 2017/3/21.
  */
class TestEventAll {

  @Test
  def testEve(): Unit ={
    val sample="D:\\WorkSpace\\zhuge\\saas20240305\\etl-dw-kudu\\src\\test\\resources\\36453Data"
    var msgs = new ListBuffer[ZGMessage]()
    val br= new BufferedReader(new InputStreamReader(new FileInputStream(new File(sample))))

    val it=br.lines().iterator()

    while(it.hasNext){
      msgs+=new ZGMessage("1",1,1,"",it.next())
    }
    br.close()
//    JsonService.parseJson(msgs)
//    val map= MsgParseService.parse(msgs)
//    val tra=  MsgTransfer.transfer(msgs,map)
//    MsgCreateTable.createTable(tra)
//    tra.foreach(m=>{
//      val (k,v)=m
//      if(k.startsWith("b_user_event_all-")){
//        println(k)
//        println(v)
//      }
//    })
    MainService.process(msgs)
  }

  @Test
  def test123(): Unit = {
    val l: Long = -1.asInstanceOf[Long]
    val stringToObject = new util.HashMap[String, Integer]()
    stringToObject.put("a",1)
    stringToObject.put("b",2)
    stringToObject.put("c",3)
    val dd: Long = stringToObject.get("a").asInstanceOf[Long]
    println(dd)

  }

  @Test
  def testHandleInsert(): Unit = {
    val userTable = client.openTable("impala::zanalytics.test1111")
    val session = client.newSession
    session.setFlushMode(SessionConfiguration.FlushMode.MANUAL_FLUSH)
    session.setMutationBufferSpace(mutationBuffer)
      val insert = userTable.newInsert()
      val row = insert.getRow

       rowLong(row, ZGMethod.ensureDBLong(12345, Long.MinValue, Long.MaxValue), 0)

      session.apply(insert)
     // session.flush()

    session.close()
  }

  @Test
  def testDianSplit(): Unit={

    val str = "impala::default.b_user_461"
    println(str.split("\\.")(0))
    println(str.split("\\.")(1))
  }

  @Test
  def testMapKeySet():Unit={
    var personInfoMap: HashMap[String,String] = new HashMap[String,String]()
    personInfoMap.put("name","hanqi")
    personInfoMap.put("weight","60kg")
    personInfoMap.put("height","178cm")

    for(str <- personInfoMap.keySet){
      println(":"+str+":")
    }


  }


  def weekOfYearCodeTest(str:String):String={
    var calendar: Calendar = Calendar.getInstance()
    calendar.setMinimalDaysInFirstWeek(4)
    calendar.setFirstDayOfWeek(Calendar.MONDAY)
    calendar.setTime(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(str))
    ""+calendar.get(Calendar.YEAR)+calendar.get(Calendar.WEEK_OF_YEAR)
  }


  def weekOfYearUDFTest(str:String):Int={
    val cal = Calendar.getInstance();
    cal.setTime(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(str))
    Integer.parseInt(new SimpleDateFormat("YYYYww").format(cal.getTime()))
  }

  @Test
  def ywFunc():Unit={
    println(weekOfYearCodeTest("2017-01-01 23:23:23"))
    println(weekOfYearCodeTest("2017-12-31 23:23:23"))
    println(weekOfYearCodeTest("2016-01-01 23:23:23"))
    println(weekOfYearCodeTest("2016-12-31 23:23:23"))
    println(weekOfYearCodeTest("2015-01-01 23:23:23"))
    println(weekOfYearCodeTest("2015-12-31 23:23:23"))

    println(weekOfYearUDFTest("2017-01-01 23:23:23"))
    println(weekOfYearUDFTest("2017-12-31 23:23:23"))
    println(weekOfYearUDFTest("2016-01-01 23:23:23"))
    println(weekOfYearUDFTest("2016-12-31 23:23:23"))
    println(weekOfYearUDFTest("2015-01-01 23:23:23"))
    println(weekOfYearUDFTest("2015-12-31 23:23:23"))

    val linkedList = new util.LinkedList[String]()

    val javaArrayList = new util.ArrayList[String]()
    for(i <- 0 to 102){
      javaArrayList.add(i,"\\N")
    }
    javaArrayList.add(0,"hanqi")
    javaArrayList.add(1,"zhangning")
    javaArrayList.add(2,"\\N")
    javaArrayList.add(3,"renxin")
    javaArrayList.add(3,"liyue")
    println(javaArrayList.asScala.mkString(","))
    if(javaArrayList.get(100).equals(null)){
      println("null")
    }
  }

}
