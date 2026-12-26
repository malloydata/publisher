#!/bin/sh
# Sends its protocol line, closes stdout and then sleeps, so it can say nothing more and leaves only when it is killed. A shell does it: Bun's own stdout is not closed by closing fd 1.
#   sh child_closes_stdout.sh <pids-file>
echo $$ >> "$1"
echo '{"type":"started","version":3}'
exec 1>&-
exec sleep 1000
