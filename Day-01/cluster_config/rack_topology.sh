#!/usr/bin/env bash
# Referenced by net.topology.script.file.name in core-site.xml
# Maps host/IP -> /dc/rack for HDFS replica placement.
MAP_FILE="/etc/hadoop/conf/rack_topology.data"
DEFAULT_RACK="/dc-pune/rack-default"
for node in "$@"; do
  rack="$(awk -v n="$node" '$1==n {print $2}' "$MAP_FILE" | head -n 1)"
  echo "${rack:-$DEFAULT_RACK}"
done
