#!/usr/bin/env bash

DEPLOY_NAME=$(jq '.auth.user' service_conf.json | sed 's/\"//g')
DEPLOY_FILE=$(jq '.server.dir' service_conf.json | sed 's/\"//g')
DEPLOY_IPS_FILE=$(jq '.server.ips_file' service_conf.json | sed 's/\"//g')

start(){
  echo "Upload bandwidth limit file..."
  for line in $(cat $DEPLOY_IPS_FILE)
  do
    scp bandwidth_controller.sh ips.txt $DEPLOY_NAME@$line:~/$DEPLOY_FILE&
  done
  wait
  count=0
  for line in $(cat $DEPLOY_IPS_FILE)
  do
  {
    count=$((count+1))
    ssh -t $DEPLOY_NAME@$line "cd ~/$DEPLOY_FILE ; nohup ./bandwidth_controller.sh "
    echo "Replica $count has limited bandwidth!"
  }
  done
  wait
}

# update config.json to replicas
start
