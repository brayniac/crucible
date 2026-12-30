mkcfg () 
{ 
    cat > $1 <<EOF
[general]
duration = "60s"
warmup = "0s"
threads = 1
[cache]
backend = "segment"
policy = "$3"
heap_size = "$2"
segment_size = "1MB"
hashtable_power = $4
hashtable_seed = [${9:-1}, 2, 3, 4]
[workload]
rate_limit = 0
[workload.trace]
path = "$5"
format = "$6"
warmup_records = $7
report_interval_records = 100000
${8:+max_records = $8}
EOF

}
