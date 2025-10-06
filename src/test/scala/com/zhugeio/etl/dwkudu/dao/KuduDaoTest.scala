package com.zhugeio.etl.dwkudu.dao

import java.util

import org.junit.Test
/**
  * Created by hanqi on 17-4-27.
  */
class KuduDaoTest {

  @Test
  def upsertUserTable()={

    var dataList : util.ArrayList[String] = new util.ArrayList[String]()
    dataList.add("4\t4\t4\t4\t4")
    //dataList.add("2\t23\t2345\t23345\t23")
    //dataList.add("2\t23\t2345\t23345\t24")
    KuduDao.handleUser("b_user_tmp",dataList)
  }

}
