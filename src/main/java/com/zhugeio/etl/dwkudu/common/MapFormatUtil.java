package com.zhugeio.etl.dwkudu.common;

import java.util.Map;

/**
 * Created by root on 2017/1/5.
 */
public class MapFormatUtil {
   public static String  format(String pattern, Map<String, Object> arguments){

       MapFormat mapFormat = new MapFormat(arguments);
       mapFormat.setLeftBrace("{");
       mapFormat.setRightBrace("}");
       return mapFormat.format(pattern);
   };
}
