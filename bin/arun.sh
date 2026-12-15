./simulation.sh

if [[ $# -eq 0 ]]; then
  count=1
else
  count=$1
fi

./runClient.sh $count

sleep 5

./closeClient.sh
./stop.sh