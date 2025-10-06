package com.zhugeio.etl.dwkudu.service

import java.util.Random
import com.zhugeio.etl.dwkudu.ZGMessage
import com.zhugeio.etl.dwkudu.cache.FrontCache
import org.apache.commons.lang.time.StopWatch
import org.apache.log4j.Logger

import java.io.{BufferedReader, InputStreamReader}
import scala.collection.mutable.ListBuffer


/**
  * Created by ziwudeng on 12/21/16.
  */
object MainService {


  val logger = Logger.getLogger(this.getClass);

  var isTest = false

  def process(msgs: ListBuffer[ZGMessage]): Unit = {
    val randomID = new java.util.Random().nextInt(Int.MaxValue)
    val watch = new StopWatch()
    watch.start()
    val startTime = watch.getTime()

    JsonService.parseJson(msgs)
    val parseJsonTime = watch.getTime()
    logger.info("randomID = "+randomID+",process.parseJson 耗时： "+ (parseJsonTime-startTime))

    val map = MsgParseService.parse(msgs)
    val parseTime = watch.getTime()
    logger.info("randomID = "+randomID+",process.parse 耗时： "+ (parseTime-parseJsonTime))

    //初始化 全局变量
    FrontCache.init()
    val initTime = watch.getTime()
    logger.info("randomID = "+randomID+",process.init 耗时： "+ (initTime-parseTime))

    val result = MsgTransfer.transfer(msgs, map)
    val transferTime = watch.getTime()
    logger.info("randomID = "+randomID+",process.transfer 耗时： "+ (transferTime-initTime))

    MsgCreateTable.createTable(result)
    val createTableTime = watch.getTime()
    logger.info("randomID = "+randomID+",process.createTable 耗时： "+ (createTableTime-transferTime))

    //写入到kudu
    MsgWriter.write(result)
    val writeTime = watch.getTime()
    logger.info("randomID = "+randomID+",process.write 耗时： "+ (writeTime-createTableTime))

    ErrorDistributeService.writeSuccessCount2SSDB(result)
    val writeSuccessCount2SSDBTime = watch.getTime()
    logger.info("randomID = "+randomID+",process.writeSuccessCount2SSDB 耗时： "+ (writeSuccessCount2SSDBTime-writeTime))

    logger.info("randomID = "+randomID+",process.end , msgs.size: " + msgs.size + ",总耗时: "+(writeSuccessCount2SSDBTime-startTime)+" .");
  }

  def main(args: Array[String]): Unit = {
    val msgs = new ListBuffer[ZGMessage]()
    val ir = new BufferedReader(new InputStreamReader(this.getClass.getClassLoader.getResourceAsStream("sample.txt")))
    val iterator = ir.lines().iterator()
    while (iterator.hasNext) {
      msgs += new ZGMessage("1", 1, 1, "", iterator.next())
      MainService.process(msgs)
    }
    ir.close()
  }
}
