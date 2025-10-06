#!/bin/bash
ps ax|grep 'com.zhugeio.etl.dwkudu.DwKuduApp' | grep -v grep | awk '{system("kill -9 "$1)}'
yarn application --list | grep 'com.zhugeio.etl.dwkudu.DwKuduApp' | awk '{system(" yarn application --kill "$1)}'
