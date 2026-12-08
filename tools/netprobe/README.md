# netprobe

Small C probes used by the performance-tuning rounds.

## io_uring_probe.c

Calls `io_uring_setup` directly (syscall 425) and reports whether the kernel
accepts it:

```bash
gcc -O2 -o /tmp/io_uring_probe io_uring_probe.c && /tmp/io_uring_probe
# io_uring_setup OK fd=3 (features=0)   ← kernel support
# io_uring_setup failed errno=...       ← unavailable
```

## tfo_sniff.c

Sniffs loopback TCP SYNs and counts the TCP Fast Open option (kind 34), used to
prove whether a client requests TFO:

```bash
gcc -O2 -o /tmp/tfo_sniff tfo_sniff.c
sudo /tmp/tfo_sniff <broker-port> <seconds>   # in parallel with a client run
# tcp_syn=4 tfo_option=0
```

Needs `CAP_NET_RAW` (root in WSL). The parser handles the fake Ethernet header
that loopback frames carry.
