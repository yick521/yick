package com.zhugeio.etl.dwkudu.common;

import org.apache.http.client.methods.HttpGet;

import java.util.List;

public interface GroupCallBack {
    public void doAction(List<HttpGet> ids);

}
