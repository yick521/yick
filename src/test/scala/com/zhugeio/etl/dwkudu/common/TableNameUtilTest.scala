package com.zhugeio.etl.dwkudu.common

import org.junit.Test
/**
  * Created by hanqi on 17-3-29.
  */
class TableNameUtilTest {
  @Test
  def test():Unit={
    println(TableNameUtil.getTableType("etmp_b_user_property_history_14"))
  }
}
