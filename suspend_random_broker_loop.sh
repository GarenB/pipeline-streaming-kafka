#!/bin/bash

brokers=("kafka-1" "kafka-2" "kafka-3")

while true; do

  selected_broker=${brokers[$RANDOM % ${#brokers[@]}]}

  echo "🔁 Random selection: $selected_broker"

  docker pause "$selected_broker"
  echo "⏸️  $selected_broker is paused for 60 seconds..."

  sleep 60

  docker unpause "$selected_broker"
  echo "▶️  $selected_broker has been resumed."

  echo "⏳ Waiting 60 seconds before the next pause..."
  sleep 60
done
