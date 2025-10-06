package com.zhugeio.etl.dwkudu.service

import com.zhugeio.tool.commons.JsonUtil
import com.zhugeio.etl.dwkudu.ZGMessage

import scala.collection.mutable.ListBuffer

/**
  * Created by ziwudeng on 9/13/16.
  */
object JsonService {

  /**
    * parseJson
    * parse string to json ,put in ZGMessage
    */
  def parseJson(msgs:ListBuffer[ZGMessage]):Unit = {

    msgs.foreach(msg=>{
      val map:java.util.Map[String,AnyRef] = JsonUtil.mapFromJson(msg.rawData)
      if(map == null){
        msg.result = -1;
        msg.error = "msg not json"
      }else{
        msg.data = map
        msg.appId = map.get("app_id").asInstanceOf[Integer]
      }
    })
  }

}