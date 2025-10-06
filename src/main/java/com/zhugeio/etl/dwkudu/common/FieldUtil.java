package com.zhugeio.etl.dwkudu.common;

/**
 * Created by root on 2017/1/5.
 */
public class FieldUtil {

    public static String wrapNullInt(String expression){
        return "COALESCE("+expression+",-1)";
    }

    public static String wrapNullString(String expression){
        return "COALESCE("+expression+",'')";
    }


    public static void main(String[] args) {
        System.out.println(wrapNullInt("a.user_id"));
    }
}
