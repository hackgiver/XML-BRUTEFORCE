# WordPress XML-RPC Brute Force Tool

High-performance brute force tool designed for testing authentication weaknesses in WordPress installations via the XML-RPC interface.

The tool focuses on speed, stability, and controlled resource usage. It leverages parallel processing to efficiently test large credential sets while maintaining predictable behavior under load.

---

## Features

- High-speed parallel execution with configurable concurrency (up to 500 threads)
- Memory-efficient wordlist handling (stream-based processing without loading full lists into memory)
- Real-time statistics:
  - Attempts per second
  - Progress tracking
  - Queue status monitoring
- Dual execution modes:
  - Producer–Consumer mode for improved stability
  - Simple mode for maximum throughput
- Connection timeout and error handling
- Automatic logging of discovered valid credentials

---

## Performance

- Sustained rates of 150+ authentication attempts per second on average systems
- Stable operation with large wordlists when properly configured
- Queue-based workload management to prevent system overload

---

## Intended Use / Legal Notice

This tool is intended exclusively for:

- Authorized security testing
- Educational and research purposes
- Penetration testing of systems you own or have explicit permission to test

Any unauthorized use against third-party systems may be illegal and is strictly discouraged.

---

## Disclaimer

This project is provided for educational and research purposes only.  
The author assumes no responsibility for misuse or damage caused by this tool.
