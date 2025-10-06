package com.zhugeio.etl.dwkudu.common

import java.util.regex.Pattern

/**
  * Created by hanqi on 17-3-28.
  */
object TableNameUtil {

  val B_USER = "b_user_"
  val B_DEVICE = "b_device_"
  val B_USER_PROPERTY = "b_user_property_"
  val B_USER_EVENT_ALL = "kudu_b_user_event_all_"
  val B_USER_EVENT_ATTR = "kudu_b_user_event_attr_"
  val B_USER_EVENT_ATTR_DORIS = "b_user_event_attr_"
  val DATA_QUALITY_EVENT_ERROR_LOG_COUNT = "data_quality_event_error_log_count_"
  val DATA_QUALITY_EVENT_ERROR_LOG_DETAIL = "data_quality_event_error_log_detail_"

  def getTableType(tableName: String): String = {
    val pa = Pattern.compile("^(([a-z]+_)+).*$")
    val matcher = pa.matcher(tableName)
    if (matcher.matches()) {
      if (matcher.group(1).startsWith(B_USER_EVENT_ALL)) {
        B_USER_EVENT_ALL
      } else if (matcher.group(1).startsWith(B_USER_EVENT_ATTR)) {
        B_USER_EVENT_ATTR
      } else if (matcher.group(1).startsWith(DATA_QUALITY_EVENT_ERROR_LOG_COUNT)) {
        DATA_QUALITY_EVENT_ERROR_LOG_COUNT
      } else if (matcher.group(1).startsWith(DATA_QUALITY_EVENT_ERROR_LOG_DETAIL)) {
        DATA_QUALITY_EVENT_ERROR_LOG_DETAIL
      } else {
        matcher.group(1)
      }
    } else {
      throw new RuntimeException("table name invalid," + tableName)
    }
  }
}
