#!/bin/bash
# Prints "time minflt majflt VmRSS RssAnon RssFile" (kB) of a process every 0.5 s while it runs.
pid=$1
while kill -0 "$pid" 2>/dev/null; do
  echo "$(date +%s.%N) $(cut -d' ' -f10,12 "/proc/$pid/stat") $(awk '/^(VmRSS|RssAnon|RssFile):/{printf "%s ", $2}' "/proc/$pid/status")"
  sleep 0.5
done
