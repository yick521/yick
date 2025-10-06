package com.zhugeio.etl.dwkudu.common

import collection.mutable._
/**
  * Created by ziwudeng on 12/21/16.
  */
object CollectionUtils {


  def mergeMap(origin:Map[String,ArrayBuffer[String]],add:collection.Map[String,collection.Seq[String]]):Unit={
    add.foreach(m=>{
      if(!origin.contains(m._1)){
        origin += (m._1-> new ArrayBuffer[String]())
      }
      val entry = origin(m._1)
      m._2.foreach(s=>{
        entry += s
      })
    })
  }
}
