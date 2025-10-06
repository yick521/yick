package com.zhugeio.etl.dwkudu.common

import org.junit.Test
import java.util
/**
  * Created by hanqi on 17-5-9.
  */
class MapFormatUtilTest {

  @Test
  def mapFormatTest():Unit ={
    val patternStr: String = "create table table_{appId} where {appId} haha {eventId}"
    val map: util.HashMap[String,Object] = new util.HashMap[String,Object]()
    map.put("appId","461")
    map.put("eventId","23232323")
    println(MapFormatUtil.format(patternStr,map))

  }
}
