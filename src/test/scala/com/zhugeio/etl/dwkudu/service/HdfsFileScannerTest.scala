package com.zhugeio.etl.dwkudu.service

import org.junit.Test
/**
  * Created by hanqi on 18-4-28.
  */
class HdfsFileScannerTest {

  @Test
  def test():Unit={
    val file = HdfsFileScaner.getRecentFileInfo("/data")
    if(file != null){
      println(file.getPath.getName+"  "+file.getModificationTime)
    }else{
      println("null")
    }
  }
}
