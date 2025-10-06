package com.zhugeio.etl.dwkudu.redis

import cn.hutool.core.util.{CharsetUtil, HexUtil}
import cn.hutool.crypto.SmUtil

import java.util.Properties
import com.zhugeio.etl.dwkudu.Config
import redis.clients.jedis.{Jedis, JedisPool, JedisPoolConfig}

/**
  * Created by ziwudeng on 9/12/16.
  */
object RedisClient {


  val jedisPool = get(Config.JEDIS_FILE, "redis")

  def get(propertyFile: String, dbPrefix: String): JedisPool = {
    val properties = new Properties()
    properties.load(this.getClass.getClassLoader.getResourceAsStream(propertyFile))
    val config = new JedisPoolConfig
    config.setTestOnBorrow(true);
    config.setTestOnReturn(true);
    config.setMaxTotal(Integer.parseInt(properties.getProperty(dbPrefix + ".pool.maxTotal")));
    config.setMaxIdle(Integer.parseInt(properties.getProperty(dbPrefix + ".pool.maxIdle")));
    config.setMinIdle(Integer.parseInt(properties.getProperty(dbPrefix + ".pool.minIdle")));
    config.setMaxWaitMillis(Integer.parseInt(properties.getProperty(dbPrefix + ".pool.maxWaitMillis")));
    if (properties.getProperty(dbPrefix + ".password").trim.nonEmpty) {
      var password = properties.getProperty(dbPrefix + ".password")
      val etype = Config.getProp(Config.ENCRYPTION_TYPE, "0").toInt
      if (etype == 2) {
        val sm4Key = Config.readFile(Config.getProp(Config.SM4_PRIKEY_PATH))
        val sm4 = SmUtil.sm4(HexUtil.decodeHex(sm4Key))
        password = sm4.decryptStr(password, CharsetUtil.CHARSET_UTF_8)
      }
      new JedisPool(config, properties.getProperty(dbPrefix + ".host"), Integer.parseInt(properties.getProperty(dbPrefix + ".port")), Integer.parseInt(properties.getProperty(dbPrefix + ".timeout")), password)
    } else {
      new JedisPool(config, properties.getProperty(dbPrefix + ".host"), Integer.parseInt(properties.getProperty(dbPrefix + ".port")), Integer.parseInt(properties.getProperty(dbPrefix + ".timeout")))
    }
  }


  def doInJedis(callback: Jedis => AnyRef): Unit = {
    var redisConnection: Jedis = null
    try {
      redisConnection = jedisPool.getResource
      callback(redisConnection)
    } finally {
      if (redisConnection != null) {
        redisConnection.close()
      }
    }
  }


  def test(): Unit = {
    doInJedis(connection => {
      connection.set("a", "3")
    })
  }


}

