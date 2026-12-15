#!/bin/bash

# 从 pri_ips.txt 文件中排除本机 IP 地址，并读取服务器 IP 地址
LOCAL_IP=$(hostname -I | awk '{print $1}')
SERVER_IPS=$(grep -v "$LOCAL_IP" ips.txt)

# 创建 qdisc 队列
sudo tc qdisc add dev eth0 root handle 1: htb default 10
# 添加初始的 class 来限制带宽
sudo tc class add dev eth0 parent 1: classid 1:1 htb rate 10mbps ceil 10mbps

# 添加 filter，匹配指定 IP 地址的流量并将其重定向到限制带宽的 class
for SERVER_IP in $SERVER_IPS; do
    sudo tc filter add dev eth0 parent 1: protocol ip prio 1 u32 match ip dst "$SERVER_IP" flowid 1:1
done



