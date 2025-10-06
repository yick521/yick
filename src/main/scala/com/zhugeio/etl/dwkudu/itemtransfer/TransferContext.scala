package com.zhugeio.etl.dwkudu.itemtransfer

import org.json.JSONObject
import useragentanalysis.UserAgent

/**
  * Created by ziwudeng on 1/5/17.
  */
class TransferContext() {

  var jo: JSONObject = null;

  var appid: Integer = null;

  var platform: Integer = null;

  var did: String = null;

  var ua: String = null;

  var ip: String = null;

  var ipResult: Array[String] = null;

  var ur: UserAgent = null;

  var business: String = null;
}
