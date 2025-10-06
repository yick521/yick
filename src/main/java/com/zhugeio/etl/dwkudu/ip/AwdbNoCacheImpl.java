package com.zhugeio.etl.dwkudu.ip;

import com.fasterxml.jackson.databind.JsonNode;

import java.io.IOException;

/**
 * 使用静态内部类方式实现的无缓存单例
 */
public class AwdbNoCacheImpl implements NodeCache {

    private static final AwdbNoCacheImpl INSTANCE = new AwdbNoCacheImpl();


    private AwdbNoCacheImpl() {
    }

    @Override
    public JsonNode get(int key, Loader loader) throws IOException {
        return loader.load(key);
    }

//    private static class SingletonHolder {
//        private static final AwdbNoCacheImpl INSTANCE = new AwdbNoCacheImpl();
//    }

    public static AwdbNoCacheImpl getInstance() {
        return INSTANCE;
    }
}
