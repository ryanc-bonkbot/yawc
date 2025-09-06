#!/usr/bin/env bash
set -euo pipefail

# Calculate median of WebSocket decompression expansion factors from yawc logs.
# Usage:
#   median_compression.sh <logfile ...>
#   cat logs.txt | median_compression.sh

if [ "$#" -gt 0 ]; then
	input_cmd=(cat "$@")
else
	if [ -t 0 ]; then
		echo "Usage: $0 <logfile ...>  # or pipe logs via stdin" >&2
		exit 1
	fi
	input_cmd=(cat -)
fi

"${input_cmd[@]}" \
	| perl -nE 'while(/\(([\d.]+)x expansion\)/g){ say $1 }' \
	| sort -n \
	| awk '
		{ vals[NR]=$1 }
		END {
			n=NR
			if (n==0) { print "No expansion factors found" > "/dev/stderr"; exit 1 }
			if (n%2==1) { printf "%.6f\n", vals[(n+1)/2] }
			else { printf "%.6f\n", (vals[n/2]+vals[n/2+1])/2 }
		}
	'
