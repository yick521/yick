package com.zhugeio.etl.dwkudu

import java.net.{URL, URLDecoder}

import com.zhugeio.etl.dwkudu.common.ZGMethod
import org.junit.Test

import scala.collection.mutable

/**
  * Created by Administrator on 2017/3/20.
  */
class ParseUrl {

  @Test
  def testElse {

    var map = new mutable.HashMap[String, String]()
    map.put("aa", "")
    println(map.getOrElse("aa", "\\N"))

    println(map.getOrElse("aa", "\\N").equals(""))


  }

  @Test
  def testNa(): Unit = {

    println("digital:" + Integer.valueOf(null))

  }

  @Test
  def testParseUrl: Unit = {
    /*
        val s="\\N";
        println(s)*/
    //搜狗 mfla 那方面是
    val urlSougou = new URL("https://www.sogou.com/web?query=mfla+%E9%82%A3%E6%96%B9%E9%9D%A2%E6%98%AF&ie=utf8&_ast=1490000256&_asf=null&w=01029901&p=40040100&dp=1&cid=&sut=3649&sst0=1490000707580&lkt=1%2C1490000704120%2C1490000704120")
    val keywordsMap = mutable.HashMap()


    println(urlSougou.getQuery)

    val query = urlSougou.getQuery
    val arrayKey = query.split("&")
    for (keyword <- arrayKey) {
      val keyValue = keyword.split("=")


      if (keyValue.length == 2) {
        println(keyValue.apply(0))
        println(keyValue.apply(1))

      }
      /* if(keyValue.apply(1)!=0){
         println(keyValue.apply(1))
       }*/


    }
    /* println(url.getHost)
     println(url.getFile)*/
    //必应 阿达 aa
    val urlBiying = new URL("http://cn.bing.com/search?q=%E9%98%BF%E8%BE%BE+aa&qs=n&form=QBLH&sp=-1&pq=%E9%98%BF%E8%BE%BE+aa&sc=0-5&sk=&cvid=29FDCB9080CF47E786624028A6E6D9D6")
    println(urlBiying.getQuery)


    //360 mda 发的 踢个人吧
    val urlQihu = new URL("https://www.so.com/s?q=mda+%E5%8F%91%E7%9A%84+%E8%B8%A2%E4%B8%AA%E4%BA%BA%E5%90%A7&src=srp&fr=none&psid=09baea5b86b7d378192a229c660a57db")
    println(urlQihu.getQuery)

    println(urlSougou.getHost)
    println(urlBiying.getHost)
    println(urlQihu.getHost)


    val baiduUrl = "https://www.baidu.com/s?wd=bad%20%E6%98%AF%E8%80%90%E8%85%90%E8%9A%80&rsv_spt=1&rsv_iqid=0xcdf22df600009890&issp=1&f=8&rsv_bp=1&rsv_idx=2&ie=utf-8&rqlang=cn&tn=baiduhome_pg&rsv_enter=1&oq=bad%2520hdka&inputT=8052&rsv_t=fc08tnt%2FO2vnrJMXzUb4bhiQb8fkly2%2Bz8fFO4NNV7rwkkA1oueGb6clwflCG285A37Q&rsv_sug3=30&rsv_pq=c16b51e80000879e&rsv_sug1=20&rsv_sug7=100&rsv_sug2=0&rsv_sug4=18901"


  }


  @Test
  def TestDecode(): Unit = {
    //println(  URLDecoder.decode("bad%20%E6%98%AF%E8%80%90%E8%85%90%E8%9A%80","UTF-8"))
   // val refererrerUrl = ZGMethod.ensureDBTextLength(256, pr.asScala.getOrElse("$ref", "\\N"))
   // val refMap = ZGMethod.parseUrl(refererrerUrl)
   // val host = ZGMethod.getHost(refererrerUrl)

  }

  @Test
  def testparseUrl(): Unit = {
    var refererrerUrl="https://www.sogou.com/web?_asf=www.sogou.com&_ast=&w=01019900&p=40040100&ie=utf8&from=index-nologin&sut=6405&sst0=1490079666844&lkt=2%2C1490079665092%2C1490079666129&sugsuv=00A0649F7B76148657504AC6DE0EC856&sugtime=1490079666844"
    val map = ZGMethod.parseUrl("https://www.sogou.com/web?_asf=www.sogou.com&_ast=&w=01019900&p=40040100&ie=utf8&from=index-nologin&sut=6405&sst0=1490079666844&lkt=2%2C1490079665092%2C1490079666129&sugsuv=00A0649F7B76148657504AC6DE0EC856&sugtime=1490079666844")
    val refMap = ZGMethod.parseUrl(refererrerUrl)
    val host = ZGMethod.getHost(refererrerUrl)
    println(refMap)
    println(host)
    var key = ZGMethod.getKeyWords("https://www.sogou.com/web?_asf=www.sogou.com&_ast=&w=01019900&p=40040100&ie=utf8&from=index-nologin&sut=6405&sst0=1490079666844&lkt=2%2C1490079665092%2C1490079666129&sugsuv=00A0649F7B76148657504AC6DE0EC856&sugtime=1490079666844", map)
    println(key.equals(""))
    if (key.equals("")) {
      key = "\\N"
    }
    println(key)

  }
}
