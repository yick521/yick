package com.zhugeio.etl.dwkudu.service

import com.zhugeio.etl.dwkudu.Config
import org.junit.Test

import java.util
import scala.collection.mutable.ArrayBuffer

/**
  * Created by ziwudeng on 12/26/16.
  */
class MsgWriterTest {

  @Test
  def testWrite(): Unit ={

//    Config.properties.setProperty(Config.DATA_DIR,"/Users/ziwudeng/IdeaProjects/etl-dw/src/test/resources/20161221");
//    val line = new ArrayBuffer[String];
//    line += "1"
//    line += "2"
//    line += "3"
//    line += "4"
//    line += "5"
//
//    val lines = new ArrayBuffer[String]()
//    lines += line.mkString("\t");
//    lines += line.mkString("\t");
//    lines += line.mkString("\t");
//    val map = new collection.mutable.HashMap[String,Seq[String]]
//    map.put("b_user_event_all-322.txt",lines);
//    MsgWriter.write(map);
    var arrList = new util.ArrayList[Object](243)
    var num=1
    while (num<243){
      arrList.set(num,""+num)
      num=num+1
    }
    println(arrList.toArray)
  }



}
