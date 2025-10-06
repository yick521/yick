package com.zhugeio.etl.dwkudu.common

import org.junit.Test

import java.sql.Timestamp
import java.text.SimpleDateFormat
import java.util.Calendar

/**
  * Created by ziwudeng on 1/20/17.
  */
class TestZGMethod {

  @Test
  def testDate1(): Unit ={

    val a1 = "1484915129360";
    val a2 = "28800000"

    println(ZGMethod.getBeginDayTime(a1,a2))
  }

  @Test
  def testDate2(): Unit ={

    val a1 = "1484915129360";
    val a2 = "28800000"

    println(ZGMethod.TimeStamp2Date(a1,a2))
  }

  @Test
  def testInt(): Unit ={
     println(ZGMethod.ensureDBInt("1.0"))
    println(ZGMethod.ensureDBInt("a3"))
    println(ZGMethod.ensureDBInt(null))
  }


  @Test
  def testIntVersion(): Unit ={
    println(ZGMethod.getIntversion("a3.2"))
    println(ZGMethod.getIntversion("3.2.3"))
    println(ZGMethod.getIntversion("v3"))
  }

  @Test
  def testUtcTime(): Unit ={
    val a2 = "28800000"
    val a1 = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse("2017-01-20 08:00:00").getTime.toString
    println(ZGMethod.TimeStamp2Date(a1,a2))
    println(ZGMethod.TimeStamp2UtcDate(a1,a2))
  }

  @Test
  def testEnsure(): Unit ={
    println(ZGMethod.ensureDBTextLength(9,"111111111111111111"));
  }

  @Test
  def testEnsureNetwork(): Unit ={
    println(ZGMethod.ensureNetwork("1"));
  }

  @Test
  def testIsNullOrEmpty(): Unit ={
    if(ZGMethod.isNullOrEmpty("\\N")){
      println("\\N")
    }

    if(ZGMethod.isNullOrEmpty("   ")){
      println("blank")
    }

    if(ZGMethod.isNullOrEmpty(null)){
      println("null")
    }
  }

  @Test
  def timeTest():Unit={
    var beginTimeInMills: Long = 0L
    var endTimeInMills: Long = 0L

    var cal: Calendar = java.util.Calendar.getInstance()
    cal.setTimeInMillis(System.currentTimeMillis())

    val timeFormatBegin: SimpleDateFormat = new SimpleDateFormat("yyyy-MM-dd 00:00:00.000")
    val timeFormatEnd: SimpleDateFormat = new SimpleDateFormat("yyyy-MM-dd 23:59:59.999")
    cal.add(Calendar.DATE,1)
    val endStr = timeFormatEnd.format(cal.getTimeInMillis)
    cal.add(Calendar.DATE,-3)
    val beginStr = timeFormatBegin.format(cal.getTimeInMillis)

    println("timePoint:"+System.currentTimeMillis()+"\n beginStr:"+beginStr+"\n endStr:"+endStr)
    println(Timestamp.valueOf(beginStr).getTime)
    println(Timestamp.valueOf(endStr).getTime)
  }

  @Test
  def testensureIPValid(): Unit ={
    println(ZGMethod.ensureIPValid("::1"))
    println(ZGMethod.ensureIPValid("FC00:0:130F::9C0:876A:130B"))
    println(ZGMethod.ensureIPValid("FC00:0000:130F:0000:0000:09C0:876A:130B"))

    println(ZGMethod.ensureIPValid("2001:0db8:85a3:0:0:8A2E:0370:7334:"))
    println(ZGMethod.ensureIPValid("2001:0db8:85a3:vcsd:0:8A2E::"))
    println(ZGMethod.ensureIPValid("22001:0gb8:85a3:0000:0000:8a2e:0370:7334"))

    println(ZGMethod.ensureIPValid("256.256.256.256"))
    println(ZGMethod.ensureIPValid("192.168.01.1"))
  }

}
