#!/bin/bash

# 使用方法说明
usage() {
    echo "Usage: $0 <file_path> <new_value>"
    echo "new_value must be 'ack' or 'dis'"
    exit 1
}

# 检查参数数量
if [ "$#" -ne 1 ]; then
    usage
fi

# 脚本参数
FILE_PATH="config.json"
NEW_VALUE="$1"

# 检查 new_value 是否为 'ack' 或 'dis'
if [ "$NEW_VALUE" != "ack" ] && [ "$NEW_VALUE" != "dis" ]; then
    usage
fi

# 检查文件是否存在
if [ ! -f "$FILE_PATH" ]; then
    echo "Error: File not found!"
    exit 1
fi

# 使用 jq 更新 JSON 文件
jq --arg nv "$NEW_VALUE" '.mem_type = $nv' "$FILE_PATH" > tmp.$$ && mv tmp.$$ "$FILE_PATH"
