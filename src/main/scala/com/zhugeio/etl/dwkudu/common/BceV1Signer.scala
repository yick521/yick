package com.zhugeio.etl.dwkudu.common

import java.nio.charset.Charset
import java.util
import java.util.Date
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

import com.zhugeio.etl.dwkudu.Config
import org.apache.commons.codec.binary.Hex

object BceV1Signer {

  val DEFAULT_ENCODING = "UTF-8"
  val UTF8 = Charset.forName(DEFAULT_ENCODING)
  val BAIDU_ID = Config.getProp(Config.BAIDU_ID)
  val BAIDU_KEY = Config.getProp(Config.BAIDU_KEY)

  def getAuth(eqid: String): util.Map[String, String] = {
    val map: util.Map[String, String] = new util.HashMap[String, String]
    val host: String = "referer.bj.baidubce.com"
    map.put("accept-encoding", "gzip, deflate")
    map.put("host", host)
    map.put("content-type", "application/json")
    map.put("accept", "*/*")
    val timestamp: Date = new Date
    val utcTimeStr: String = DateUtils.formatAlternateIso8601Date(timestamp)
    map.put("x-bce-date", utcTimeStr)
    val authString: String = "bce-auth-v1" + "/" + BAIDU_ID + "/" + utcTimeStr + "/" + 1800
    val signingKey: String = sha256Hex(BAIDU_KEY, authString)
    val canonicalURI: String = "/v1/eqid" + "/" + eqid
    val canonicalHeader: String = "host:" + host
    val canonicalRequest: String = "GET" + "\n" + canonicalURI + "\n\n" + canonicalHeader
    val signature: String = sha256Hex(signingKey, canonicalRequest)
    val authorization: String = authString + "/" + "host" + "/" + signature
    map.put("authorization", authorization)
    map
  }


  def sha256Hex(signingKey: String, stringToSign: String): String = try {
    val mac: Mac = Mac.getInstance("HmacSHA256")
    mac.init(new SecretKeySpec(signingKey.getBytes(UTF8), "HmacSHA256"))
    new String(Hex.encodeHex(mac.doFinal(stringToSign.getBytes(UTF8))))
  } catch {
    case e: Exception =>
      throw new RuntimeException("Fail to generate the signature", e)
  }

}
