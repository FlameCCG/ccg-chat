#!/bin/bash
reso_addr='crpi-v6obuxu47xng63fm.cn-hangzhou.personal.cr.aliyuncs.com/ccg-chat/social-rpc-dev'
tag='latest'
pod_ip="192.168.40.6"
container_name="ccg-chat-social-rpc-test"
docker stop ${container_name}
docker rm ${container_name}
#docker rmi ${reso_addr}:${tag}
#docker pull ${reso_addr}:${tag}
docker run -p 10004:10004 -e POD_IP=${pod_ip}  --name=${container_name} -d ${reso_addr}:${tag}

# 如果需要指定配置文件的
# docker run -p 10001:8080 --network imooc_easy-im -v /easy-im/config/user-rpc:/user/conf/ --name=${container_name} -d ${reso_addr}:${tag}
