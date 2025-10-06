package com.zhugeio.etl.dwkudu.itemtransfer

import org.json.JSONObject

/**
  * Created by ziwudeng on 1/5/17.
  */
trait Transfer {
  def transfer(context:TransferContext,item: JSONObject, eqidKeys: collection.Map[String, String],toKafkaJson:com.alibaba.fastjson.JSONObject): collection.Map[String, collection.Seq[String]] ;
}
