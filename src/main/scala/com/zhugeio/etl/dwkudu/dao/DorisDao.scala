package com.zhugeio.etl.dwkudu.dao

import com.zhugeio.etl.dwkudu.Config
import org.apache.commons.codec.binary.Base64
import org.apache.http.HttpHeaders
import org.apache.http.client.methods.HttpPut
import org.apache.http.entity.StringEntity
import org.apache.http.impl.client.{DefaultRedirectStrategy, HttpClients}
import org.apache.http.util.EntityUtils

import java.io.{BufferedReader, IOException, InputStreamReader}
import java.nio.charset.StandardCharsets
import java.util

object DorisDao {

  val DORIS_HOST = Config.getProp(Config.DORIS_HOST, "realtime-1")

  val DORIS_DB = Config.getProp(Config.DORIS_DB, "zanalytics")

  val DORIS_USER = Config.getProp(Config.DORIS_USER, "root")

  val DORIS_PASSWORD = Config.getProp(Config.DORIS_PASSWORD, "zanalytics")

  val DORIS_HTTP_PORT = Config.getInt(Config.DORIS_HTTP_PORT, 18030)

  var appTables: util.List[String] = new util.ArrayList[String]()


  val httpClientBuilder = HttpClients.custom().setRedirectStrategy(new DefaultRedirectStrategy {
    override def isRedirectable(method: String): Boolean = true
  })

  def handleInsert(tableName: String, kuduData: util.List[String]): Unit = {
    val dataNum = kuduData.size()
    val stringBuilder = new java.lang.StringBuilder()
    for (i <- 0 until dataNum) {
      val dataArr = kuduData.get(i)
      stringBuilder.append(dataArr + "\n")
    }
    if (stringBuilder.length() > 0) {
      stringBuilder.deleteCharAt(stringBuilder.length() - 1)
    }
    val loadData = stringBuilder.toString()
    val loadUrl = s"http://$DORIS_HOST:$DORIS_HTTP_PORT/api/$DORIS_DB/$tableName/_stream_load"
    val put = new HttpPut(loadUrl)
    val entity = new StringEntity(loadData, "UTF-8")
    put.setHeader(HttpHeaders.EXPECT, "100-continue")
    put.setHeader(HttpHeaders.AUTHORIZATION, basicAuthHeader(DORIS_USER, DORIS_PASSWORD))
    put.setEntity(entity)
    val client = httpClientBuilder.build()
    try {
      val response = client.execute(put)
      val loadResult = if (response.getEntity != null) {
        EntityUtils.toString(response.getEntity)
      } else {
        ""
      }
      val statusCode = response.getStatusLine.getStatusCode
      if (statusCode != 200) {
        println(loadResult)
        throw new IOException(s"Stream load failed, statusCode=$statusCode load result=$loadResult")
      }
    } catch {
      case e: Exception =>
        e.printStackTrace()
    } finally {
      client.close()
    }
  }


  def basicAuthHeader(username: String, password: String): String = {
    val tobeEncode = username + ":" + password
    val encoded = Base64.encodeBase64(tobeEncode.getBytes(StandardCharsets.UTF_8))
    s"Basic " + new String(encoded)
  }

  def handleUser(tableName: String, kuduData: util.List[String]): Unit = {
    handleInsert(tableName, kuduData)
  }

  def handleUserProp(tableName: String, kuduData: util.List[String]): Unit = {
    handleInsert(tableName, kuduData)
  }


  def handleDeviceNotEmpty(tableName: String, kuduData: util.List[String]): Unit = {
    handleInsert(tableName, kuduData)
  }

  def handleDeviceEmpty(tableName: String, kuduData: util.List[String]): Unit = {
    handleInsert(tableName, kuduData)

  }

  def handleEventAttr(tableName: String, kuduData: util.List[String]): Unit = {
    handleInsert(tableName, kuduData)
  }

}
