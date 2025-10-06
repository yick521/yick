#!/bin/bash

project="dw-kudu"
targetDir="etl-dw-kudu"
deploy="private"

rm -rf src/main/resources

sbt clean

sbt assembly

mkdir -p ${targetDir}

rm -rf ${targetDir}/*

cp -r config/${deploy}/* ${targetDir}

cp README ${targetDir}
cp target/scala-2.12/etl-${project}-assembly-2.0-SNAPSHOT.jar ${targetDir}

tar -zcvf ${targetDir}.tar.gz ${targetDir}
