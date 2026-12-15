#!/bin/bash

# 删除当前目录下所有以server.*.log为名字的文件
find . -type f -name "server.*.log" -delete

find . -type f -name "client.*.log" -delete