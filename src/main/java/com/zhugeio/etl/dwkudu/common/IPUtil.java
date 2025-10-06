package com.zhugeio.etl.dwkudu.common;

import java.net.Inet4Address;

/**
 * Created by root on 2017/1/5.
 */
public class IPUtil {
    public static String getIp() {
        try {
            return Inet4Address.getLocalHost().getHostAddress();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    public static String getIpUnderline(){
        return getIp().replaceAll("\\.", "_");
    }
}
