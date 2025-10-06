package com.zhugeio.etl.dwkudu.common

import org.junit.Test

/**
  * Created by ziwudeng on 2/23/17.
  */
class TestIp {

  @Test
  def t(): Unit ={
    val a = "([0-9]+)\\.([0-9]+)\\.([0-9]+)\\.([0-9]+)";
    println("03.03.223.3".matches(a))

  }

}
