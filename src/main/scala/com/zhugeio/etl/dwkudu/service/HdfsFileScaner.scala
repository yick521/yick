package com.zhugeio.etl.dwkudu.service

import java.io.IOException
import java.util

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, FileSystem, LocalFileSystem, Path}
import org.apache.log4j.Logger
import com.zhugeio.etl.dwkudu.Config
import org.apache.hadoop.hdfs.DistributedFileSystem

import scala.collection.convert.decorateAsScala._

/**
  * Created by hanqi on 17-2-28.
  */
object HdfsFileScaner {

  val filesystem = initHdfsFilesys()
  val logger = Logger.getLogger(HdfsFileScaner.getClass)

  def initHdfsFilesys(): FileSystem = {
    try {
      if (Config.getProp(Config.FLAG_HA).trim.equals("true")) {
        val conf = new Configuration()
        conf.set("fs.defaultFS", Config.getProp(Config.DEFAULTFS))

        val nameServices = Config.getProp(Config.DFS_NAMESERVICES)
        conf.set("dfs.nameservices", nameServices)

        val key1 = "dfs.ha.namenodes." + nameServices
        val value1 = Config.getProp(Config.DFS_HA_NAMESPACE)
        conf.set(key1, value1);

        val key2 = "dfs.namenode.rpc-address." + nameServices + "." + value1.split(",")(0)
        val value2 = Config.getProp(Config.RPCZ1)
        conf.set(key2, value2)

        val key3 = "dfs.namenode.rpc-address." + nameServices + "." + value1.split(",")(1)
        val value3 = Config.getProp(Config.RPCZ2)
        conf.set(key3, value3)

        val key4 = "dfs.client.failover.proxy.provider." + nameServices
        conf.set(key4, "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider");
        conf.set("fs.hdfs.impl", classOf[DistributedFileSystem].getName());
        conf.set("fs.file.impl", classOf[LocalFileSystem].getName())
        FileSystem.get(conf)

      } else {
        val conf = new Configuration()
        conf.set("fs.defaultFS", Config.getProp(Config.DEFAULTFS))
        conf.set("fs.hdfs.impl", classOf[DistributedFileSystem].getName());
        conf.set("fs.file.impl", classOf[LocalFileSystem].getName())
        FileSystem.get(conf)
      }
    } catch {
      case e: IOException => {
        logger.error("init hdfs FileSystem exception, exiting the etl-parquet-merge :")
        e.printStackTrace()
        System.exit(1)
        null
      }
    }
  }

  //获取hdfs上最新的IP库文件
  def getRecentFileInfo(prefix: String): FileStatus = {
    val beginMills = System.currentTimeMillis()
    var tmpFileStatus: FileStatus = null
    var tmpFileTime = 0L
    val list = new util.ArrayList[String]()
    val path = new Path(prefix)
    if (!filesystem.exists(path)) {
      return null
    }
    val status = filesystem.listFiles(path, true)
    while (status.hasNext) {
      var fileInfo = status.next()
      if (fileInfo.getModificationTime > tmpFileTime) {
        tmpFileTime = fileInfo.getModificationTime;
        tmpFileStatus = fileInfo
      }
    }
    logger.info("listFiles:" + prefix + "," + (System.currentTimeMillis() - beginMills))
    if (tmpFileTime != 0L) {
      tmpFileStatus
    } else {
      null
    }
  }
}
