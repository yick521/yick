package com.zhugeio.etl.dwkudu

/**
  * Created by ziwudeng on 12/21/16.
  */
  class ZGMessage(var topic:String, val partition:Integer, var offset:Long,var key:String,var rawData:String) {



    var result:Integer=0
    var appId:Integer=0
    var sdk:Integer=0
    var data:java.util.Map[String,java.lang.Object]=null
    var json:String=""
    var error:String=""

    override def toString = s"ZGMessage(result=$result, appId=$appId, sdk=$sdk, json=$json, rawData=$rawData, error=$error, topic=$topic, partition=$partition, offset=$offset, key=$key)"
  }
