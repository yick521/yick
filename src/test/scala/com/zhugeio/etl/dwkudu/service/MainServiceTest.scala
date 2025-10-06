package com.zhugeio.etl.dwkudu.service

import java.io.{BufferedReader, FileInputStream, InputStreamReader}

import com.zhugeio.etl.dwkudu.ZGMessage
import com.zhugeio.etl.dwkudu.Config
import org.junit.Test

import scala.collection.mutable.ListBuffer

/**
  * Created by hanqi on 17-6-21.
  */
class MainServiceTest {
  @Test
  def testProcess():Unit={

    var msgs = new ListBuffer[ZGMessage]()
    val bufferedReader: BufferedReader = new BufferedReader(new InputStreamReader(this.getClass.getClassLoader.getResourceAsStream("36453Data")))
    var line: String = bufferedReader.readLine()
    while(line != null){
      println(line)
      msgs += new ZGMessage("1", 1, 1,"1", line)
      line = bufferedReader.readLine()
    }
    bufferedReader.close();
    MainService.process(msgs)
  }

  @Test
  def testConfig():Unit={
    println(Config.getProp(Config.BLACK_APPIDS).split(",").toSet.size)
  }
}
