#!/bin/bash
source /etc/profile

pid=$$
project=etl-dw-kudu
tmpFile=/tmp/${project}-check$$

ps aux|grep "/etlApp/${project}/shell/start-dataquality-dw.sh" |grep -v grep| awk -v PID=$pid '{if($2!=PID){ print $0}}' | wc -l | awk '{print $1}' > $tmpFile
pidOthers=$(cat $tmpFile)
if [ $pidOthers -gt 0 ]
then
   echo "has other shell"
   exit 1
fi

rm -f $tmpFile

sh /etlApp/etl-dw-kudu/shell/stop-dataquality-dw.sh
mkdir -p /etlLog/etl-dw-kudu-dataquality
nohup spark-submit --class com.zhugeio.etl.dwkudu.dataquality.DwKuduForDataQuality --files /etlApp/etl-dw-kudu/config/company_user_property_table,/etlApp/etl-dw-kudu/config/data_quality_tableList,/etlApp/etl-dw-kudu/config/redis.properties,/etlApp/etl-dw-kudu/config/impala_db.properties,/etlApp/etl-dw-kudu/config/log4j_dwkudu.properties,/etlApp/etl-dw-kudu/config/TableMode,/etlApp/etl-dw-kudu/config/data_quality_table_app,/etlApp/etl-dw-kudu/config/config.properties,/etlApp/etl-dw-kudu/config/front_db.properties --master yarn --deploy-mode cluster --driver-memory 1g --executor-memory 4g --conf "spark.executor.cores=8" --conf "spark.yarn.maxAppAttempts=0" --conf "spark.task.maxFailures=1"  --conf "spark.dynamicAllocation.enabled=false" --conf "spark.executor.instances=1" --conf "spark.yarn.executor.memoryOverhead=1024" --conf "spark.executor.extraJavaOptions=-Dlog4j.configuration=log4j_dwkudu.properties -XX:+UseG1GC -verbose:gc -XX:+PrintGCDetails -XX:+PrintGCTimeStamps" --conf "spark.streaming.kafka.maxRatePerPartition=200" /etlApp/etl-dw-kudu/etl-dw-kudu-assembly-2.0-SNAPSHOT.jar 10 > /etlLog/etl-dw-kudu-dataquality/etl-dw-kudu-dataquality.log &
