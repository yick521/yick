package com.zhugeio.etl.dwkudu.ip;

import org.junit.Test;

import java.util.Arrays;

/**
 * Created by hanqi on 18-4-28.
 */
public class IPTest {

    @Test
    public void test() throws Exception{
        //IP.load("/data");
        System.out.println(Arrays.toString(IP.find("0.0.0.0")));
/*        System.out.println(IP.find("8.8.8.8").length);
        System.out.println(Arrays.toString(IP.find("118.28.8.8")));
        System.out.println(IP.find("118.28.8.8").length);
        System.out.println(Arrays.toString(IP.find("123.207.139.135")));
        System.out.println(IP.find("123.207.139.135").length);*/

    }
}
