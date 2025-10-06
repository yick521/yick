package com.zhugeio.etl.dwkudu.db;

import cn.hutool.core.util.CharsetUtil;
import cn.hutool.core.util.HexUtil;
import cn.hutool.crypto.SmUtil;
import cn.hutool.crypto.symmetric.SM4;
import com.zhugeio.etl.dwkudu.Config;
import com.zhugeio.etl.dwkudu.common.SimpleConfig;
import com.mchange.v2.c3p0.ComboPooledDataSource;

import javax.sql.DataSource;
import java.util.HashMap;
import java.util.Map;

/**
 * Created by hanqi on 17-3-28.
 */
public class Datasource {
    public static DataSource front = getDataSource("/front_db.properties", "front_db");
    public static DataSource impalaDS = getImpalaDataSource("/impala_db.properties", "impala_db");

    public static DataSource getDataSource(String propertyFile, String dbPrefix) {
        try {
            SimpleConfig properties = SimpleConfig.config(propertyFile);
            ComboPooledDataSource ds = new ComboPooledDataSource();
            ds.setDriverClass(properties.get(dbPrefix + ".driverClass"));
            ds.setJdbcUrl(properties.get(dbPrefix + ".url"));
            ds.setUser(properties.get(dbPrefix + ".username"));
            String password = properties.get(dbPrefix + ".password");
            int etype = Config.getInt(Config.ENCRYPTION_TYPE(), 0);
            if (etype == 2) {
                String sm4Key = Config.readFile(Config.getProp(Config.SM4_PRIKEY_PATH()));
                SM4 sm4 = SmUtil.sm4(HexUtil.decodeHex(sm4Key));
                password = sm4.decryptStr(password, CharsetUtil.CHARSET_UTF_8);
            }
            ds.setPassword(password);
            ds.setMinPoolSize(properties.getInt(dbPrefix + ".minPoolSize"));
            ds.setMaxPoolSize(properties.getInt(dbPrefix + ".maxPoolSize"));
            ds.setPreferredTestQuery(properties.get(dbPrefix + ".testQuery"));
            ds.setMaxIdleTime(25000);
            System.out.println("初始化mysql连接: " + propertyFile + ",  " + properties.get(dbPrefix + ".driverClass") + ",  " + properties.get(dbPrefix + ".url") + ",  " + properties.get(dbPrefix + ".testQuery"));
            ds.setTestConnectionOnCheckout(true);
            ds.getConnection().close();
            System.out.println(String.format("init db success:%s:%s", propertyFile, dbPrefix));
            return ds;
        } catch (Exception e) {
            e.printStackTrace();
            System.err.println(String.format("init db fail:%s:%s", propertyFile, dbPrefix));
            throw new RuntimeException(e);
        }
    }

    public static DataSource getImpalaDataSource(String propertyFile, String dbPrefix) {
        try {
            SimpleConfig properties = SimpleConfig.config(propertyFile);
            ComboPooledDataSource ds = new ComboPooledDataSource();
            ds.setDriverClass(properties.get(dbPrefix + ".driverClass"));
            ds.setJdbcUrl(properties.get(dbPrefix + ".url"));
            ds.setPreferredTestQuery(properties.get(dbPrefix + ".testQuery"));
            ds.setUser(properties.get(dbPrefix + ".username"));
            ds.setPassword(properties.get(dbPrefix + ".password"));
            ds.setMaxIdleTime(25000);
            System.out.println("初始化impala连接: " + propertyFile + ",  " + properties.get(dbPrefix + ".driverClass") + ",  " + properties.get(dbPrefix + ".url") + ",  " + properties.get(dbPrefix + ".testQuery"));
            ds.setTestConnectionOnCheckout(true);
            ds.getConnection().close();
            System.out.println(String.format("init db success:%s:%s", propertyFile, dbPrefix));
            return ds;
        } catch (Exception e) {
            e.printStackTrace();
            System.err.println(String.format("init db fail:%s:%s", propertyFile, dbPrefix));
            throw new RuntimeException(e);
        }

    }

}
