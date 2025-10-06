#!/bin/bash
ps ax|grep 'com.zhugeio.etl.dwkudu.dataquality.DwKuduForDataQuality' | grep -v grep | awk '{system("kill -9 "$1)}'
yarn application --list | grep 'com.zhugeio.etl.dwkudu.dataquality.DwKuduForDataQuality' | awk '{system(" yarn application --kill "$1)}'