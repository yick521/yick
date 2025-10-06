import sbt.Keys.{libraryDependencies, _}

checksums in update := Nil

ivyScala := ivyScala.value map {
  _.copy(overrideScalaVersion = true)
}

lazy val root = (project in file(".")).
  settings(
    name := "etl-dw-kudu",
    version := "2.0-SNAPSHOT",
    scalaVersion := "2.12.8",
    publishTo := Some("Sonatype Snapshots Nexus" at "http://192.168.0.15:8081/nexus/content/repositories/snapshots/"),
    credentials += Credentials(Path.userHome / ".ivy2" / ".credentials")
  )

  .settings(
    libraryDependencies += "junit" % "junit" % "4.11" % "test",
    libraryDependencies += "org.apache.kudu" % "kudu-client" % "1.10.0",
    libraryDependencies += "com.zhugeio" % "zhugeio-tool" % "1.0.0-RELEASE",
    libraryDependencies += "org.apache.spark" % "spark-streaming_2.12" % "3.3.2" % "provided",
    //        libraryDependencies += "org.apache.spark" % "spark-streaming_2.12" % "3.3.2" ,
    libraryDependencies += "org.apache.spark" % "spark-streaming-kafka-0-10_2.12" % "3.3.2",
    libraryDependencies += "log4j" % "log4j" % "1.2.17",
    libraryDependencies += "mysql" % "mysql-connector-java" % "8.0.16",
    libraryDependencies += "com.google.code.gson" % "gson" % "2.7",
    libraryDependencies += "org.apache.commons" % "commons-lang3" % "3.0",
    libraryDependencies += "com.mchange" % "c3p0" % "0.9.2.1",
    libraryDependencies += "com.google.guava" % "guava" % "19.0",
    libraryDependencies += "com.cloudera.impala.jdbc" % "hive_metastore" % "2.5.37",
    libraryDependencies += "com.cloudera.impala.jdbc" % "hive_service" % "2.5.37",
    libraryDependencies += "com.cloudera.impala.jdbc" % "ImpalaJDBC41" % "2.5.37",
    libraryDependencies += "com.cloudera.impala.jdbc" % "ql" % "2.5.37",
    libraryDependencies += "com.cloudera.impala.jdbc" % "TCLIServiceClient" % "2.5.37",
    libraryDependencies += "org.apache.thrift" % "libfb303" % "0.9.0",
    libraryDependencies += "org.apache.thrift" % "libthrift" % "0.9.0",
    libraryDependencies += "org.slf4j" % "slf4j-api" % "1.5.11",
    libraryDependencies += "org.slf4j" % "slf4j-log4j12" % "1.5.11",
    libraryDependencies += "org.json" % "json" % "20160810",
    libraryDependencies += "com.alibaba" % "fastjson" % "2.0.7",
    libraryDependencies += "org.bouncycastle" % "bcprov-jdk15on" % "1.68" % "provided",
    libraryDependencies += "cn.hutool" % "hutool-all" % "5.8.16",
    libraryDependencies += "com.zhugeio" % "iptransform" % "2.0",
    libraryDependencies += "com.zhugeio" % "useragent" % "3.1",
    libraryDependencies += "commons-httpclient" % "commons-httpclient" % "3.1",
    libraryDependencies += "commons-io" % "commons-io" % "2.5",
    libraryDependencies += "joda-time" % "joda-time" % "2.3",
    libraryDependencies += "org.apache.httpcomponents" % "httpasyncclient" % "4.1.3",
    libraryDependencies += "redis.clients" % "jedis" % "2.6.0",
    libraryDependencies += "com.oceanbase" % "oceanbase-client" % "2.4.3",
    libraryDependencies += "org.apache.httpcomponents" % "httpclient" % "4.5.3",
    // 强制统一依赖版本
    dependencyOverrides += "com.google.code.gson" % "gson" % "2.7"
  ).settings(
)

assemblyMergeStrategy in assembly := {
  case PathList("META-INF", xs@_*) => MergeStrategy.discard
  case x => MergeStrategy.first
}
