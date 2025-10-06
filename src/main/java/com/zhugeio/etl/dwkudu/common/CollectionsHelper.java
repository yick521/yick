package com.zhugeio.etl.dwkudu.common;

import org.apache.http.client.methods.HttpGet;

import java.util.ArrayList;
import java.util.List;

public class CollectionsHelper {

    public static void splitGroup(int size, List<HttpGet> ids, GroupCallBack callBack) {
        if (ids == null || ids.size() == 0) {
            return;
        }
        boolean doAction = false;
        List temp = new ArrayList<HttpGet>();
        int total = ids.size();

        for (int i = 0; i < ids.size(); i++) {
            doAction = false;
            temp.add(ids.get(i));

            if (temp.size() == size || (i == total - 1)) {
                doAction = true;
            }

            if (doAction) {
                callBack.doAction(temp);
                temp = new ArrayList<HttpGet>();
            }
        }
    }


}
