package com.zhugeio.etl.dwkudu.service

import java.nio.charset.StandardCharsets
import java.util
import java.util.Collections
import java.util.concurrent.CountDownLatch

import com.zhugeio.etl.dwkudu.Config
import com.zhugeio.etl.dwkudu.common.{BceV1Signer, CollectionsHelper, GroupCallBack}
import org.apache.commons.io.IOUtils
import org.apache.http.HttpResponse
import org.apache.http.client.config.RequestConfig
import org.apache.http.client.methods.HttpGet
import org.apache.http.concurrent.FutureCallback
import org.apache.http.impl.nio.client.HttpAsyncClientBuilder
import org.apache.log4j.Logger

import scala.collection.convert.decorateAsJava._
import scala.collection.convert.decorateAsScala._
import scala.collection.mutable

object BaiBuKeyWordService {
  val logger = Logger.getLogger(BaiBuKeyWordService.getClass)
  val BAI_URL = Config.getProp(Config.BAIDU_URl)
  val maxRetryNum=Config.getInt(Config.MAX_RETRYNUM)
  val batchSize=Config.getInt(Config.BATCH_SIZE)
  var countDownLatch: CountDownLatch = null
  val reusestSocketTimeout=Config.getInt(Config.REQUEST_SOCKETTIMEOUT)
  val reusestConnectTimeout=Config.getInt(Config.REQUEST_CONNECTTIMEOUT)
  val requestConfig = RequestConfig.custom.setSocketTimeout(reusestSocketTimeout).setConnectTimeout(reusestConnectTimeout).build
  val httpclient = HttpAsyncClientBuilder.create.setDefaultRequestConfig(requestConfig).build
  def getListResult(cacheNoKeyWordEqids: mutable.HashSet[String]): List[String] = {
    var listResult = Collections.synchronizedList(new util.ArrayList[String])
    httpclient.start()
    val requests = generateGet(cacheNoKeyWordEqids)
    countDownLatch = new CountDownLatch(maxRetryNum * requests.size)
    CollectionsHelper.splitGroup(batchSize, requests.toList.asJava, new GroupCallBack {
      override def doAction(splitRequests: util.List[HttpGet]): Unit = {
        splitRequests.asScala.foreach(request => {
          sendRequest(request, 1, maxRetryNum, listResult)
        })
      }
    })
    countDownLatch.await()
    listResult.asScala.toList

  }

  def generateGet(eqids: mutable.Set[String]): mutable.HashSet[HttpGet] = {
    val requestSet = new mutable.HashSet[HttpGet]
    eqids.foreach(eqid => {
      // val request = new HttpGet("http://aaa/v1/eqid" + "/" + eqid)
      val request = new HttpGet(BAI_URL + "/" + eqid)
      val headMap = BceV1Signer.getAuth(eqid)

      headMap.asScala.foreach(h => {
        val (key, value) = h
        request.addHeader(key, value)
      })
      requestSet.add(request)
    })
    requestSet
  }

  def sendRequest(request: HttpGet, retriedNumTmp: Integer, maxRetryNum: Integer, list: util.List[String]): Unit = {
    var retriedNum = retriedNumTmp
    httpclient.execute(request, new FutureCallback[HttpResponse] {
      override def completed(response: HttpResponse): Unit = {
        for (i <- retriedNum.toInt to maxRetryNum) {
          countDownLatch.countDown()
        }
        val status = response.getStatusLine.getStatusCode
        if (status == 200) {
          list.add(IOUtils.toString(response.getEntity.getContent(), StandardCharsets.UTF_8))
        } else (
          logger.warn("checkout " + request)
          )
      }

      override def failed(ex: Exception): Unit = {
        countDownLatch.countDown()
        if (retriedNum < maxRetryNum) {
          retriedNum += 1
          sendRequest(request, retriedNum, maxRetryNum, list)
        }
        logger.error("failed:"+ex)
      }

      override def cancelled() = {
        countDownLatch.countDown()
      }
    })


  }

}
