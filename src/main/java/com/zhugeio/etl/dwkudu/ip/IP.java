package com.zhugeio.etl.dwkudu.ip;

import com.zhugeio.etl.dwkudu.Config;
import com.zhugeio.etl.dwkudu.service.HdfsFileScaner;
import org.apache.commons.io.IOUtils;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.Charset;
import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Created by hanqi on 18-3-14.
 */

public class IP {

    public static boolean enableFileWatch = false;
    private static int offset;
    private static int[] index = new int[65536];
    private static ByteBuffer dataBuffer;
    private static ByteBuffer indexBuffer;
    private static Long lastModifyTime = 0L;
    private static ReentrantLock lock = new ReentrantLock();

    static {
        try{
            init();
        }catch (Exception e){
            e.printStackTrace();
            throw new ExceptionInInitializerError("IP.class init fails");
        }
    }

    public static void init() throws Exception{
        String reloadFlag = Config.getPropForIPFile(Config.RELOAD_IP_FILE()).trim();
        if(reloadFlag.contentEquals("true")){
            IP.enableFileWatch=true;
        }
        String ipFileDir = Config.getPropForIPFile(Config.IP_FILE_DIR());
        load(ipFileDir);
    }

    public static void load(String ipFileDir) throws Exception{
        FileStatus fileStatus = HdfsFileScaner.getRecentFileInfo(ipFileDir);
        load(fileStatus);
        if (enableFileWatch) {
            watch(ipFileDir);
        }
    }

    private static void load(FileStatus fileStatus) throws Exception{
        if(fileStatus == null){
            throw new Exception("There's something wrong with the ip data file in HDFS. Please check the hdfs path:"+Config.getPropForIPFile(Config.IP_FILE_DIR()));
        }
        lastModifyTime = fileStatus.getModificationTime();
        lock.lock();
        try {
            dataBuffer = ByteBuffer.wrap(copyToBytes(fileStatus));
            dataBuffer.position(0);
            offset = dataBuffer.getInt(); // indexLength
            byte[] indexBytes = new byte[offset];
            dataBuffer.get(indexBytes, 0, offset - 4);
            indexBuffer = ByteBuffer.wrap(indexBytes);
            indexBuffer.order(ByteOrder.LITTLE_ENDIAN);

            for (int i = 0; i < 256; i++) {
                for (int j = 0; j < 256; j++) {
                    index[i * 256 + j] = indexBuffer.getInt();
                }
            }
            indexBuffer.order(ByteOrder.BIG_ENDIAN);
        } finally {
            lock.unlock();
        }
    }

    private static void watch(String ipDIr) {

        long rate = Config.getIntForIPFile(Config.RELOAD_RATE_SECOND());
        Executors.newScheduledThreadPool(1).scheduleAtFixedRate(new Runnable() {
            @Override
            public void run() {
                try{
                    FileStatus fileStatus = HdfsFileScaner.getRecentFileInfo(ipDIr);
                    long time = fileStatus.getModificationTime();
                    if (time > lastModifyTime) {
                        System.out.println("ip data file will reload in time :"+new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date(time))+":");
                        load(fileStatus);
                    }
                }catch (Exception e){
                    System.err.println("Loading ip data file fails in "+new Date());
                    System.exit(1);
                }

            }
        }, rate * 1000L, rate * 1000L, TimeUnit.MILLISECONDS);
    }

    public static byte[] copyToBytes(FileStatus file) throws Exception{

        ByteArrayOutputStream f=new ByteArrayOutputStream();
        byte [] bs = null;
        FSDataInputStream fInput = HdfsFileScaner.filesystem().open(file.getPath());
        try{
            IOUtils.copy(fInput,f);
            bs = f.toByteArray();
        }catch (Exception e){
            e.printStackTrace();
        }finally {
            try{
                fInput.close();
            }catch (Exception e){
                e.printStackTrace();
            }
            try{
                if(f != null){
                    f.close();
                }
            }catch (Exception e){
                e.printStackTrace();
            }

        }
        return bs;
    }

    public static String[] find(String ip) {
        String[] ips = ip.split("\\.");
        int prefix_value = (Integer.valueOf(ips[0]) * 256 + Integer.valueOf(ips[1]));
        long ip2long_value = ip2long(ip);
        int start = index[prefix_value];
        int max_comp_len = offset - 262144 - 4;
        long tmpInt;
        long index_offset = -1;
        int index_length = -1;
        byte b = 0;
        for (start = start * 9 + 262144; start < max_comp_len; start += 9) {
            tmpInt = int2long(indexBuffer.getInt(start));
            if (tmpInt >= ip2long_value) {
                index_offset = bytesToLong(b, indexBuffer.get(start + 6), indexBuffer.get(start + 5), indexBuffer.get(start + 4));
                index_length = ((0xFF & indexBuffer.get(start + 7)) << 8) + (0xFF & indexBuffer.get(start + 8));
                break;
            }
        }

        byte[] areaBytes;

        lock.lock();
        try {
            dataBuffer.position(offset + (int) index_offset - 262144);
            areaBytes = new byte[index_length];
            dataBuffer.get(areaBytes, 0, index_length);
        } finally {
            lock.unlock();
        }

        return new String(areaBytes, Charset.forName("UTF-8")).split("\t", -1);
    }

    private static long bytesToLong(byte a, byte b, byte c, byte d) {
        return int2long((((a & 0xff) << 24) | ((b & 0xff) << 16) | ((c & 0xff) << 8) | (d & 0xff)));
    }
    private static int str2Ip(String ip)  {
        String[] ss = ip.split("\\.");
        int a, b, c, d;
        a = Integer.parseInt(ss[0]);
        b = Integer.parseInt(ss[1]);
        c = Integer.parseInt(ss[2]);
        d = Integer.parseInt(ss[3]);
        return (a << 24) | (b << 16) | (c << 8) | d;
    }

    private static long ip2long(String ip)  {
        return int2long(str2Ip(ip));
    }

    private static long int2long(int i) {
        long l = i & 0x7fffffffL;
        if (i < 0) {
            l |= 0x080000000L;
        }
        return l;
    }
}