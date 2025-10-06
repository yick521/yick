package com.zhugeio.etl.dwkudu.service

/**
  * Created by ziwudeng on 12/21/16.
  */

import java.io.{BufferedReader, InputStreamReader, _}
import com.zhugeio.etl.dwkudu.ZGMessage
import com.zhugeio.etl.dwkudu.toufang.AdtfMainService
import org.junit._

import scala.collection.mutable.ListBuffer

class MainTest {

  @Test
  def testMain(): Unit ={
    //testOne("/home/hanqi/Desktop/privateKUDU/36453Data")
    testAdtf("/Users/yanghongyue/SSworkspace/ronglianyun/RLworkspace/etl-private/etl-dw-kudu/src/test/resources/sample.txt")
    println("MainTest testMain end.")
  }

  def testAdtf(sample:String): Unit ={
    var msgs = new ListBuffer[ZGMessage]()
    val ir = new BufferedReader(new InputStreamReader(this.getClass.getClassLoader.getResourceAsStream("sample.txt")))
    var line:String = null
    val iterator = ir.lines().iterator()
    while(iterator.hasNext){
      msgs+=new ZGMessage("1",1,1,"",iterator.next())
    }
    ir.close()
    AdtfMainService.process(msgs)
  }
  @Test
  def testOne(): Unit ={
    var msgs = new ListBuffer[ZGMessage]()
    val ir = new BufferedReader(new InputStreamReader(this.getClass.getClassLoader.getResourceAsStream("sample.txt")))
    var line:String = null
    val iterator = ir.lines().iterator()
    while(iterator.hasNext){
      msgs+=new ZGMessage("1",1,1,"",iterator.next())
    }
    ir.close()
    MainService.process(msgs)
  }


  @Test
  def testO(): Unit = {
    var msgs = new ListBuffer[ZGMessage]()
    val ir = new BufferedReader(new InputStreamReader(this.getClass.getClassLoader.getResourceAsStream("test_dw.log")))
    var line: String = null
    val iterator = ir.lines().iterator()
    while (iterator.hasNext) {
      msgs += new ZGMessage("1", 1, 1, "", iterator.next())
    }
    ir.close()
    MainService.process(msgs)
  }

  @Test
  def testTime():Unit={
    println(MsgTransfer.isExpireTime(null,"2017-05-13 00:00:00"))
    println(MsgTransfer.isExpireTime(null,"2017-05-12 23:59:59"))
    println(MsgTransfer.isExpireTime(null,"2017-05-15 13:23:23"))
    println(MsgTransfer.isExpireTime(null,"2017-05-16 23:59:59.999"))
    println(MsgTransfer.isExpireTime(null,"2017-05-17 00:00:00.000"))
  }
  @Test
  def testStr():Unit={
    var str=", , , , ,"
    println(str.split(",").size)
  }
}
