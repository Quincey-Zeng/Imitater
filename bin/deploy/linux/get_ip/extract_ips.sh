#!/bin/bash

# 检查 data.csv 文件是否存在
if [ ! -f "data.csv" ]; then
    echo "data.csv 文件不存在"
    exit 1
fi

# 提取公网 IP 并写入文件
awk -F',' 'NR>1 { print $3 }' data.csv > ec2-ip.txt

# 提取内网 IP 并追加写入文件
awk -F',' 'NR>1 { print $4 }' data.csv >> ec2-ip.txt
